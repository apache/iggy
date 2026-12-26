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

//! The gateway server: its configuration, the listeners it binds, and the connection loop that
//! reads Kafka requests and writes their responses.

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::{Buf, BufMut, Bytes, BytesMut};
use iggy_kafka_wire::KafkaWireError;
use kafka_protocol::messages::{ApiKey, RequestHeader};
use kafka_protocol::protocol::Decodable;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, SemaphorePermit, broadcast};
use tokio::task::{AbortHandle, JoinSet};
use tokio::time::{Instant, timeout, timeout_at};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tracing::{debug, error, info, warn};
use tracing_appender::non_blocking::WorkerGuard;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::filter::LevelFilter;

use crate::auth::{
    AuthError, AuthenticatedPrincipal, FailedLoginThrottle, PrincipalResolver, SaslAuthenticator,
};
use crate::bridge::{IggyBridge, PermissionBoard, UserAccess};
use crate::cluster_id::ClusterId;
use crate::coordinator::{Coordination, CoordinationConfig};
use crate::error::{KafkaProtocolError, Result};
use crate::group::{AnotherGateway, GroupCoordinator, GroupCoordinatorConfig};
use crate::listener::{
    BROKERS_BY_CLIENT_CIDR, BrokerEntry, ClientNetworkBroker, ListenerConfig, NetworkEndpoints,
    SecurityProtocol, check_brokers, check_brokers_by_client_cidr, endpoints_by_network, peers_of,
    select_endpoints,
};
use crate::observability::{
    Census, CensusSource, CloseCause, Disconnect, FrameTimeout, ListenerCensus, Observability,
    Pool, PoolCensus,
};
use crate::protocol::api::{
    API_KEY_DESCRIBE_ACLS, API_KEY_SASL_AUTHENTICATE, API_KEY_SASL_HANDSHAKE, BrokerAdvertise,
    Brokers, ConnectionState, DEFAULT_KAFKA_PORT, DEFAULT_NODE_ID, ERROR_ILLEGAL_SASL_STATE,
    ERROR_INVALID_REQUEST, ERROR_NONE, ERROR_SASL_AUTHENTICATION_FAILED,
    ERROR_UNKNOWN_SERVER_ERROR, ERROR_UNSUPPORTED_SASL_MECHANISM, GatewayState, HandleOutcome,
    SASL_ADVERTISED_DESCRIBE_ACLS_VERSIONS, decode_acl_filter, decode_sasl_auth_bytes,
    decode_sasl_mechanism, describe_acls_outcome, encode_error_for_key, handle_connection_request,
    respond_describe_acls_error, sasl_authenticate_outcome, sasl_handshake_outcome,
};
use crate::protocol::auto_topic_creation::{self, AutoTopicCreationConfig};
use crate::protocol::bounds_guard::{MAX_REQUEST_ELEMENTS, MAX_SASL_AUTH_BYTES};
use crate::protocol::handlers::api_versions::Advertisement;
use crate::protocol::handlers::topic_config::DEFAULT_MAX_TOPICS_PER_ADMIN_REQUEST;
use crate::protocol::header::{request_header_version, response_header_version};
use crate::protocol::sasl::{
    RAW_TOKEN_ACCEPTED, SASL_AUTHENTICATE_MAX_VERSION, SASL_HANDSHAKE_VERSION, SaslAction,
    SaslState, parse_plain,
};
use crate::tls::{IdentityError, TlsConfig, TlsState};

const READ_CHUNK: usize = 65536;
const GATEWAY_LOG_TARGET: &str = env!("CARGO_CRATE_NAME");

/// How long a start tries again to set up the coordinator log while Iggy is not ready, and the
/// pause between tries. The same as for the bridge's connect in `main.rs`.
const COORDINATION_STARTUP_LIMIT: Duration = Duration::from_secs(60);
const COORDINATION_STARTUP_RETRY: Duration = Duration::from_secs(1);

/// Builds the log filter, forcing the Iggy SDK quiet unless the operator asked otherwise.
///
/// This is a credential-disclosure control, not noise reduction. The SDK logs the username it
/// signed in with at INFO on every successful login, and this gateway drives that path once per
/// authentication with a *Kafka client's* username, so at INFO every principal that connects ends
/// up in the gateway's log. Because the line fires only on success, what leaks is precisely the
/// set of valid accounts.
///
/// Appending the directive rather than only supplying a default is the point. Reading `RUST_LOG`
/// and using it verbatim silently drops this the moment anyone sets it, including on the run
/// commands this repository's own documentation gives. An explicit `iggy=` directive still wins,
/// so raising it deliberately for debugging remains possible.
///
/// `EnvFilter` matches targets by prefix, so `iggy=warn` also catches this crate. The gateway gets
/// its own directive at the operator's default level, since the longer target wins, and without it
/// every authentication decision this gateway logs would be filtered out.
fn sdk_quieted_filter(rust_log: Option<&str>) -> String {
    let base = rust_log.unwrap_or("info");
    let base = if base.trim().is_empty() { "info" } else { base };
    let directives: Vec<&str> = base.split(',').map(str::trim).collect();
    if directives
        .iter()
        .any(|directive| directive.starts_with("iggy="))
    {
        return base.to_string();
    }
    let names_gateway = directives
        .iter()
        .any(|directive| directive.split(['=', '[']).next() == Some(GATEWAY_LOG_TARGET));
    if names_gateway {
        return format!("{base},iggy=warn");
    }
    let default_level = directives
        .iter()
        .rev()
        .copied()
        .find(|directive| directive.parse::<LevelFilter>().is_ok())
        .unwrap_or("info");
    format!("{base},iggy=warn,{GATEWAY_LOG_TARGET}={default_level}")
}

/// The settings of a [`KafkaGateway`]. `main` reads them from the `IGGY_KAFKA_*` environment, and
/// [`Default`] gives one `PLAINTEXT` listener on `127.0.0.1:9093`.
#[derive(Debug, Clone)]
pub struct GatewayConfig {
    /// The listeners, one per security protocol (`IGGY_KAFKA_LISTENERS`, or the single-listener
    /// `IGGY_KAFKA_BIND_ADDR` form). Which of them run SASL and which run TLS is what the
    /// protocol says; `tls` holds the material the TLS ones share.
    pub listeners: Vec<ListenerConfig>,
    /// Certificate, key and client-authentication policy for every `SSL` and `SASL_SSL` listener.
    /// Required exactly when one of those exists.
    pub tls: Option<TlsConfig>,
    /// The largest request frame a connection accepts, in bytes (`IGGY_KAFKA_MAX_FRAME_SIZE`). A
    /// larger length prefix closes the connection.
    pub max_frame_size: usize,
    /// Maximum concurrent connections each listener accepts before rejecting new ones. Every
    /// listener has its own allowance, so clients of one cannot use up another's.
    pub max_connections: usize,
    /// Bound on how long an accepted connection may sit idle before sending the next
    /// frame's length prefix. Kafka brokers default `connections.max.idle.ms` to 10 minutes;
    /// match that so well-behaved idle clients aren't dropped.
    pub idle_timeout: Duration,
    /// How long the rest of a frame may take to arrive after its length prefix
    /// (`IGGY_KAFKA_READ_TIMEOUT_SECS`).
    pub read_timeout: Duration,
    /// How long one response may take to write (`IGGY_KAFKA_WRITE_TIMEOUT_SECS`).
    pub write_timeout: Duration,
    /// Cap on how long graceful shutdown waits for in-flight connections to finish. Without
    /// this, a connection idling inside `idle_timeout` (10 minutes by default) would otherwise
    /// hold shutdown open past typical orchestrator grace periods (e.g. Kubernetes' default
    /// 30s `terminationGracePeriodSeconds`).
    pub shutdown_drain_timeout: Duration,
    /// Consumer-group timeouts and capacity caps. The `IGGY_KAFKA_MAX_*` group variables set the
    /// caps.
    pub group: GroupCoordinatorConfig,
    /// Topics one admin request can name (`IGGY_KAFKA_MAX_TOPICS_PER_ADMIN_REQUEST`), as
    /// [`GatewayState::max_topics_per_admin_request`] describes.
    pub max_topics_per_admin_request: usize,
    /// This gateway's number among the gateways fronting one Iggy cluster
    /// (`IGGY_KAFKA_INSTANCE_ID`). It is the high half of every producer id handed out by
    /// `InitProducerId`, which Kafka requires to be cluster-unique; two gateways left on the
    /// same number hand out the same ids.
    pub instance_id: u16,
    /// How long an unauthenticated connection may sit between frames, and how long a TLS
    /// handshake or a certificate identity lookup may take.
    ///
    /// Separate from `idle_timeout` because that one is sized for a well-behaved idle client (10
    /// minutes, matching a real broker) and applies to connections that have proven who they are.
    /// A connection that has proven nothing still holds a `max_connections` permit, so it gets a
    /// budget measured in seconds instead.
    pub pre_auth_timeout: Duration,
    /// Credential verifications the gateway runs at once, across every connection.
    ///
    /// Each one costs an Argon2id verify on an Iggy shard thread that has no blocking pool, so
    /// unauthenticated traffic can otherwise pile that work onto the server with nothing but
    /// shape-valid tokens. `max_connections` alone is not a bound on that: it caps sockets, not
    /// the work each one can ask Iggy to do. Verifications beyond this queue rather than fail,
    /// since a rejected login is indistinguishable from a wrong password to the client.
    ///
    /// This bounds the gateway's side only. A verification that times out frees its slot, but the
    /// login it started keeps hashing inside Iggy, so a slow server can briefly carry more than
    /// this many.
    ///
    /// Four by default, which stays under the shard count of any node with 16 or fewer physical
    /// cores. A default above that is no bound at all on the deployments most likely to run one
    /// gateway in front of one node; a larger node raises it deliberately.
    ///
    /// Client certificate user lookups get the same number of slots again, separate from these.
    pub max_concurrent_authentications: usize,
    /// Whether a `Metadata` lookup of a missing topic creates it
    /// (`IGGY_KAFKA_AUTO_CREATE_TOPICS_ENABLED`). Off by default.
    pub auto_topic_creation: AutoTopicCreationConfig,
    /// This gateway's node id among `brokers` (`IGGY_KAFKA_NODE_ID`). Metadata names it as the
    /// leader of every partition.
    pub node_id: u16,
    /// Every gateway in front of the Iggy cluster, this one included (`IGGY_KAFKA_BROKERS`).
    /// Empty for a gateway alone.
    pub brokers: Vec<BrokerEntry>,
    /// The endpoints advertised to the clients of named networks instead of the listener's own
    /// (`IGGY_KAFKA_BROKERS_BY_CLIENT_CIDR`). Empty by default, so every client gets the listener's
    /// endpoints.
    pub brokers_by_client_cidr: Vec<ClientNetworkBroker>,
    /// Whether the gateways share the consumer groups through the coordinator log in Iggy
    /// (`IGGY_KAFKA_COORDINATOR_LOG`). Off here by default. `load_config` in `main.rs` makes it
    /// [`CoordinatorLog::Preferred`] when the bridge is on, `IGGY_KAFKA_BROKERS` lists the
    /// gateways and the variable is unset.
    pub coordinator_log: CoordinatorLog,
    /// How the coordinator log behaves. `IGGY_KAFKA_OFFSETS_RETENTION_MINUTES` sets its offsets
    /// retention.
    pub coordination: CoordinationConfig,
}

impl Default for GatewayConfig {
    fn default() -> Self {
        Self {
            listeners: vec![ListenerConfig::new(
                SecurityProtocol::Plaintext,
                format!("127.0.0.1:{DEFAULT_KAFKA_PORT}"),
            )],
            tls: None,
            max_frame_size: 8 * 1024 * 1024,
            max_connections: 1024,
            idle_timeout: Duration::from_mins(10),
            read_timeout: Duration::from_secs(15),
            write_timeout: Duration::from_secs(10),
            shutdown_drain_timeout: Duration::from_secs(25),
            group: GroupCoordinatorConfig::default(),
            max_topics_per_admin_request: DEFAULT_MAX_TOPICS_PER_ADMIN_REQUEST,
            instance_id: 0,
            pre_auth_timeout: Duration::from_secs(15),
            max_concurrent_authentications: 4,
            auto_topic_creation: AutoTopicCreationConfig::default(),
            node_id: DEFAULT_NODE_ID,
            brokers: Vec::new(),
            brokers_by_client_cidr: Vec::new(),
            coordinator_log: CoordinatorLog::Off,
            coordination: CoordinationConfig::default(),
        }
    }
}

/// Whether the gateways share the consumer groups through the coordinator log. The log needs the
/// bridge, and a bridge user that may read Iggy's metadata change log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CoordinatorLog {
    /// This gateway keeps its groups in memory alone.
    Off,
    /// On while the bridge can read the change log. Without it, the gateway runs as with
    /// [`Self::Off`] and warns, so a bridge user that lacks `manage_servers` keeps working.
    Preferred,
    /// On. The gateway does not start when the bridge cannot read the change log.
    Required,
}

impl GatewayConfig {
    /// Whether any listener runs the SASL exchange.
    ///
    /// Switching a listener to SASL is a breaking change for every client already talking to it:
    /// the two SASL keys only appear in that listener's `ApiVersions` advertisement while it is
    /// on, and unauthenticated clients stop being served there.
    ///
    /// On a listener without SASL the keys are still answered, with `ILLEGAL_SASL_STATE` and an
    /// empty mechanism list, because a well-formed response exists for them unlike a genuinely
    /// unknown key. They are kept out of the advertisement so nothing is invited into an exchange
    /// that cannot finish.
    #[must_use]
    pub fn sasl_enabled(&self) -> bool {
        self.listeners
            .iter()
            .any(|listener| listener.protocol.uses_sasl())
    }

    /// Whether any listener speaks TLS.
    #[must_use]
    pub fn tls_enabled(&self) -> bool {
        self.listeners
            .iter()
            .any(|listener| listener.protocol.uses_tls())
    }

    /// Whether some listener turns client certificates into Iggy identities: an `SSL` listener
    /// with client authentication on.
    #[must_use]
    pub fn maps_certificate_identities(&self) -> bool {
        self.tls
            .as_ref()
            .is_some_and(|tls| tls.client_auth.is_enabled())
            && self
                .listeners
                .iter()
                .any(|listener| listener.protocol.authenticates_by_certificate())
    }

    /// Refuses a consumer group cap or an admin topic cap that serves no client. A cap of 0
    /// refuses every group, member or admin request. The bounds guard refuses a request with more
    /// than [`MAX_REQUEST_ELEMENTS`] array elements before any cap applies, so a member or topic
    /// cap above that number promises groups and requests that the guard refuses. `main.rs` and
    /// [`KafkaGateway::run`] both check the configuration here.
    ///
    /// # Errors
    ///
    /// [`KafkaProtocolError::InvalidConfig`] that names the variable of the first cap out of
    /// range.
    pub fn check_limits(&self) -> Result<()> {
        let caps = [
            ("IGGY_KAFKA_MAX_GROUPS", self.group.max_groups),
            (
                "IGGY_KAFKA_MAX_MEMBERS_PER_GROUP",
                self.group.max_members_per_group,
            ),
            ("IGGY_KAFKA_MAX_TOTAL_MEMBERS", self.group.max_total_members),
            (
                "IGGY_KAFKA_MAX_MEMBER_BLOB_BYTES",
                self.group.max_member_blob_bytes,
            ),
            (
                "IGGY_KAFKA_MAX_GROUP_ROSTER_BYTES",
                self.group.max_group_roster_bytes,
            ),
            (
                "IGGY_KAFKA_MAX_TOPICS_PER_ADMIN_REQUEST",
                self.max_topics_per_admin_request,
            ),
        ];
        if let Some((variable, _)) = caps.iter().find(|(_, cap)| *cap == 0) {
            return Err(KafkaProtocolError::InvalidConfig(format!(
                "{variable} must be greater than 0"
            )));
        }
        let element_bound = [
            (
                "IGGY_KAFKA_MAX_MEMBERS_PER_GROUP",
                self.group.max_members_per_group,
                "the SyncGroup request of a group leader holds one assignment per member",
            ),
            (
                "IGGY_KAFKA_MAX_TOPICS_PER_ADMIN_REQUEST",
                self.max_topics_per_admin_request,
                "an admin request holds at least one array element per topic",
            ),
        ];
        for (variable, cap, why) in element_bound {
            if cap > MAX_REQUEST_ELEMENTS {
                return Err(KafkaProtocolError::InvalidConfig(format!(
                    "{variable} {cap} exceeds {MAX_REQUEST_ELEMENTS}, the most array elements \
                     that one request can carry, and {why}"
                )));
            }
        }
        Ok(())
    }
}

/// Binds the gateway's TCP listener with a deep accept backlog.
///
/// `tokio::net::TcpListener::bind` delegates to mio, which hardcodes `listen(fd, 128)`
/// (`mio-*/src/net/tcp/listener.rs`) on every non-Horizon/Haiku target, independent of how high
/// `max_connections` is configured. A burst larger than 128 simultaneous connects - a
/// consumer-group rebalance, a deployment rollout, a load-balancer failover - overflows the
/// kernel's accept queue; with the Linux default `net.ipv4.tcp_abort_on_overflow=0` the SYNs are
/// silently dropped and clients retry on exponential SYN backoff (1s, 3s, 7s), which reads as a
/// network fault rather than a server limit. Bind through `socket2` instead and request
/// `SOMAXCONN` (4096 on Linux >= 5.4), matching `core/message_bus/src/socket_opts.rs`'s
/// precedent for the identical problem.
///
/// Deliberately synchronous and callable from both `main` and the test harness
/// (`tests/common/server.rs`) so the tuned bind path is what integration tests actually exercise,
/// not a bare `TcpListener::bind`.
///
/// # Errors
///
/// Returns an error if `addr` does not parse as `host:port`, or if bind/listen/conversion to a
/// Tokio listener fails.
pub fn bind_listener(addr: &str) -> Result<TcpListener> {
    let socket_addr: SocketAddr = addr.parse().map_err(|e| {
        KafkaProtocolError::InvalidConfig(format!("invalid bind address '{addr}': {e}"))
    })?;
    let socket = socket2::Socket::new(
        socket2::Domain::for_address(socket_addr),
        socket2::Type::STREAM,
        Some(socket2::Protocol::TCP),
    )?;
    socket.set_reuse_address(true)?;
    socket.bind(&socket_addr.into())?;
    socket.listen(libc::SOMAXCONN)?;
    socket.set_nonblocking(true)?;
    let std_listener: std::net::TcpListener = socket.into();
    Ok(TcpListener::from_std(std_listener)?)
}

/// A listener bound by the caller, paired with the configuration it was bound from.
pub struct BoundListener {
    pub(crate) config: ListenerConfig,
    pub(crate) socket: TcpListener,
}

impl BoundListener {
    /// Pairs `socket` with the `config` that it was bound from.
    #[must_use]
    pub const fn new(config: ListenerConfig, socket: TcpListener) -> Self {
        Self { config, socket }
    }

    /// The address the socket is actually bound to.
    ///
    /// # Errors
    ///
    /// Returns the socket's error when the address cannot be read.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.socket.local_addr()
    }
}

/// Binds every listener in `config`, through [`bind_listener`].
///
/// # Errors
///
/// Returns the first bind failure, naming the listener's protocol and address.
pub fn bind_listeners(config: &GatewayConfig) -> Result<Vec<BoundListener>> {
    config
        .listeners
        .iter()
        .map(|listener| {
            let socket = bind_listener(&listener.bind_addr).map_err(|error| {
                KafkaProtocolError::InvalidConfig(format!(
                    "failed to bind the {} listener on {}: {error}",
                    listener.protocol, listener.bind_addr
                ))
            })?;
            Ok(BoundListener::new(listener.clone(), socket))
        })
        .collect()
}

/// The Kafka gateway. [`Self::run`] serves Kafka clients on bound listeners, and answers their
/// requests through the Iggy bridge when [`Self::with_bridge`] set one.
pub struct KafkaGateway {
    config: Arc<GatewayConfig>,
    authenticator: Option<Arc<dyn SaslAuthenticator>>,
    bridge: Option<Arc<IggyBridge>>,
    principal_resolver: Option<Arc<dyn PrincipalResolver>>,
    cluster_id: Option<ClusterId>,
    observability: Arc<Observability>,
}

/// Owned by [`KafkaGateway::run`] and shared by every connection it serves.
struct SharedAuth {
    authenticator: Option<Arc<dyn SaslAuthenticator>>,
    /// Looks up the Iggy user a client certificate names. The bridge, unless a test swaps one in.
    resolver: Option<Arc<dyn PrincipalResolver>>,
    slots: Semaphore,
    /// Certificate user lookups, kept apart from `slots` so a burst of either kind cannot starve
    /// the other of its budget.
    lookup_slots: Semaphore,
    failed_logins: FailedLoginThrottle,
}

impl SharedAuth {
    fn new(
        authenticator: Option<Arc<dyn SaslAuthenticator>>,
        resolver: Option<Arc<dyn PrincipalResolver>>,
        max_concurrent: usize,
    ) -> Self {
        Self {
            authenticator,
            resolver,
            slots: Semaphore::new(max_concurrent),
            lookup_slots: Semaphore::new(max_concurrent),
            failed_logins: FailedLoginThrottle::default(),
        }
    }
}

/// One listener as its accept loop and its connections see it.
struct Listener {
    protocol: SecurityProtocol,
    broker: BrokerAdvertise,
    /// The gateways this listener lists in Metadata.
    brokers: Arc<Brokers>,
    /// The endpoints the clients of named networks are told instead of `broker` and `brokers`.
    networks: Vec<NetworkEndpoints>,
    /// Whether this listener names a principal, by SASL or by a verified client certificate.
    /// Decides whether `DescribeAcls` is advertised and answered.
    acls_enabled: bool,
    /// Whether a connection here that names no principal is served as
    /// [`AuthenticatedPrincipal::anonymous`]. True on every listener without SASL once any
    /// listener of the gateway names principals, so the permission gates hold there too.
    anonymous_without_principal: bool,
}

impl Listener {
    /// The state of a connection from `peer`, with the endpoints of the longest network that
    /// holds it, or the listener's own.
    fn connection_state(&self, peer: SocketAddr) -> ConnectionState {
        let (broker, brokers) = select_endpoints(&self.networks, peer.ip())
            .map_or((&self.broker, &self.brokers), |endpoints| {
                (&endpoints.broker, &endpoints.brokers)
            });
        ConnectionState::for_listener(broker.clone(), self.protocol.uses_sasl(), self.acls_enabled)
            .with_brokers(Arc::clone(brokers))
            .with_peer(peer)
    }

    const fn advertisement(&self) -> Advertisement {
        Advertisement {
            sasl: self.protocol.uses_sasl(),
            acls: self.acls_enabled,
        }
    }
}

impl KafkaGateway {
    /// A gateway with `config`, no bridge, no SASL authenticator and metrics of its own. The `with_*`
    /// methods add the rest.
    #[must_use]
    pub fn new(config: GatewayConfig) -> Self {
        Self {
            config: Arc::new(config),
            authenticator: None,
            bridge: None,
            principal_resolver: None,
            cluster_id: None,
            observability: Arc::new(Observability::new()),
        }
    }

    /// Reports metrics and readiness to `observability`, which an [`HttpEndpoint`] serves.
    ///
    /// Without it the gateway keeps its own, which nothing reads.
    ///
    /// [`HttpEndpoint`]: crate::observability::HttpEndpoint
    #[must_use]
    pub fn with_observability(mut self, observability: Arc<Observability>) -> Self {
        self.observability = observability;
        self
    }

    /// Serve requests against `bridge` instead of the stub answers.
    ///
    /// `None` is the default and keeps every handler on its stub. The bridge also resolves the
    /// Iggy user a client certificate names, unless [`Self::with_principal_resolver`] supplies
    /// something else.
    #[must_use]
    pub fn with_bridge(mut self, bridge: Option<Arc<IggyBridge>>) -> Self {
        self.bridge = bridge;
        self
    }

    /// Reports `cluster_id`, already loaded from Iggy, instead of loading it in [`Self::run`].
    ///
    /// `main` loads it before it binds the listeners, so a client is never queued behind the
    /// calls to Iggy. Without a bridge or this, the id is random and lasts as long as the
    /// process.
    #[must_use]
    pub fn with_cluster_id(mut self, cluster_id: ClusterId) -> Self {
        self.cluster_id = Some(cluster_id);
        self
    }

    /// Supplies the verifier that SASL credentials are checked against.
    ///
    /// Required when a listener runs SASL: a gateway that demands authentication with nothing to
    /// authenticate against would refuse every client, so [`Self::run`] rejects that combination
    /// at startup rather than at the first login attempt.
    #[must_use]
    pub fn with_authenticator(mut self, authenticator: Arc<dyn SaslAuthenticator>) -> Self {
        self.authenticator = Some(authenticator);
        self
    }

    /// Supplies the lookup that turns a client certificate's mapped name into an Iggy user.
    ///
    /// The bridge does this by default. A test drives the certificate path without an Iggy
    /// server by supplying its own.
    #[must_use]
    pub fn with_principal_resolver(mut self, resolver: Arc<dyn PrincipalResolver>) -> Self {
        self.principal_resolver = Some(resolver);
        self
    }

    /// Accept Kafka wire connections on every listener until `shutdown` fires, then drain
    /// in-flight tasks.
    ///
    /// The listeners must already be bound by the caller. This lets tests and `main` bind the
    /// ports before spawning the task, eliminating the TOCTOU race of bind-drop-rebind.
    ///
    /// # Errors
    ///
    /// Returns an error on invalid config, unusable TLS material, or a panic in the accept loop of
    /// a listener. An `accept()` error ends nothing: the loop retries it. With a bridge and no
    /// [`Self::with_cluster_id`], also returns the bridge's error when it cannot load the cluster
    /// id from Iggy.
    pub async fn run(
        self,
        listeners: Vec<BoundListener>,
        mut shutdown: broadcast::Receiver<()>,
    ) -> Result<()> {
        self.config.check_limits()?;
        self.check_sasl_wiring(&listeners)?;
        let tls = self.check_tls_wiring(&listeners)?;
        if listeners.is_empty() {
            return Err(KafkaProtocolError::InvalidConfig(
                "no listener is configured".into(),
            ));
        }
        let resolver = self.principal_resolver.clone().or_else(|| {
            self.bridge
                .clone()
                .map(|bridge| bridge as Arc<dyn PrincipalResolver>)
        });
        let acls_by_certificate = tls
            .as_ref()
            .is_some_and(|tls| tls.config().client_auth.is_enabled());
        let names_principals = |protocol: SecurityProtocol| {
            protocol.uses_sasl() || (protocol.authenticates_by_certificate() && acls_by_certificate)
        };
        let any_names_principals = listeners
            .iter()
            .any(|listener| names_principals(listener.config.protocol));
        self.check_broker_list(&listeners)?;

        let mut bound = Vec::with_capacity(listeners.len());
        for BoundListener { config, socket } in listeners {
            let local_addr = socket.local_addr()?;
            let broker = BrokerAdvertise::for_listener(&config, local_addr)?;
            // instance_id is logged because it is the only way to tell from a running process
            // which half of the producer-id space this gateway owns. Two gateways left on the
            // default collide silently, and a config file cannot be diffed against a live
            // deployment.
            info!(
                "kafka {} listener bound on {} (advertised as {}:{}, node id {}, instance id {})",
                config.protocol,
                local_addr,
                broker.host,
                broker.port,
                self.config.node_id,
                self.config.instance_id
            );
            let protocol = config.protocol;
            let brokers = self.brokers_of(protocol, &broker);
            let networks = self.networks_of(protocol);
            bound.push((
                Arc::new(Listener {
                    protocol,
                    broker,
                    brokers,
                    networks,
                    acls_enabled: names_principals(protocol),
                    anonymous_without_principal: any_names_principals && !protocol.uses_sasl(),
                }),
                socket,
            ));
        }

        // Cancelled on shutdown so connection tasks exit instead of sitting in idle waits until
        // `idle_timeout` (or forever if that is raised). Created before the state so the group
        // coordinator can take a child token: a parked JoinGroup or SyncGroup waiter would
        // otherwise hold the drain open for a full rebalance timeout.
        let cancel = CancellationToken::new();
        let cluster_id = self.cluster_id().await?;
        // The binary prepared it before binding, with retries. This covers an embedded gateway.
        if let Some(bridge) = &self.bridge {
            bridge.prepare_consumer_offsets().await?;
        }
        let state = Arc::new(self.shared_state(cluster_id, &cancel).await?);

        let shared_auth = Arc::new(SharedAuth::new(
            self.authenticator.clone(),
            resolver,
            self.config.max_concurrent_authentications,
        ));
        let tracker = TaskTracker::new();
        let drain_timeout = self.config.shutdown_drain_timeout;

        if let Some(tls) = &tls {
            // Not tracked: it ends on the cancel token, which the drain fires first.
            drop(tokio::spawn(
                Arc::clone(tls).reload_until_cancelled(cancel.child_token()),
            ));
        }

        let mut accept_loops =
            self.accept_on(bound, &state, &shared_auth, &tracker, &cancel, tls.as_ref());

        let outcome = tokio::select! {
            result = shutdown.recv() => {
                match result {
                    Ok(()) => info!("kafka listener shutdown requested"),
                    // Capacity-1 channel: lagged means a signal was sent before we polled -
                    // treat as shutdown.
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        info!("kafka listener shutdown requested (lagged)");
                    }
                    Err(broadcast::error::RecvError::Closed) => {}
                }
                Ok(())
            }
            // An accept loop ends early only by a panic, since shutdown is what the other branch
            // is for.
            Some(finished) = accept_loops.join_next() => match finished {
                Ok(()) => Ok(()),
                Err(join_error) => Err(io::Error::other(join_error).into()),
            },
        };
        // First, so an orchestrator sends no new client here while the connections drain.
        self.observability.draining();
        // The accept loops stop first, so no connection is spawned after the drain starts waiting.
        // Aborted, not cancelled: the connections still answer while the drain hands groups over.
        accept_loops.shutdown().await;
        drain(&state, &tracker, &cancel, drain_timeout).await;
        // After the drain, so no connection starts one after it, and before `run` returns, so
        // none still runs when the bridge signs out.
        state
            .shutdown_auto_topic_creation(auto_topic_creation::SHUTDOWN_WAIT)
            .await;
        self.observability.stopped();
        outcome
    }

    /// Starts an accept loop on each listener of `bound`, then reports the gateway as serving.
    fn accept_on(
        &self,
        bound: Vec<(Arc<Listener>, TcpListener)>,
        state: &Arc<GatewayState>,
        auth: &Arc<SharedAuth>,
        tracker: &TaskTracker,
        cancel: &CancellationToken,
        tls: Option<&Arc<TlsState>>,
    ) -> JoinSet<()> {
        let mut accept_loops = JoinSet::new();
        let mut connection_limits = Vec::with_capacity(bound.len());
        for (listener, socket) in bound {
            let conn_limiter = Arc::new(Semaphore::new(self.config.max_connections));
            connection_limits.push((listener.protocol, Arc::clone(&conn_limiter)));
            let _: AbortHandle = accept_loops.spawn(accept_loop(AcceptLoop {
                socket,
                listener,
                config: Arc::clone(&self.config),
                state: Arc::clone(state),
                auth: Arc::clone(auth),
                tracker: tracker.clone(),
                conn_limiter,
                cancel: cancel.clone(),
                tls: tls.cloned(),
                observability: Arc::clone(&self.observability),
            }));
        }
        let census = ServingView {
            state: Arc::clone(state),
            auth: Arc::clone(auth),
            connection_limits,
            max_connections: self.config.max_connections,
            max_concurrent_authentications: self.config.max_concurrent_authentications,
            maps_certificates: self.config.maps_certificate_identities(),
        };
        // Only when `/ready` has a reader: the probe opens an Iggy session of its own.
        let iggy = self
            .bridge
            .as_ref()
            .filter(|_| self.observability.is_published())
            .map(|bridge| bridge.reach());
        self.observability.serving(Arc::new(census), iggy);
        accept_loops
    }

    /// The state every connection of [`Self::run`] shares. The group coordinator stops with
    /// `cancel`. With the coordinator log, the groups are shared with the other gateways. Without
    /// it, the listed gateway with the lowest node id coordinates every group.
    async fn shared_state(
        &self,
        cluster_id: ClusterId,
        cancel: &CancellationToken,
    ) -> Result<GatewayState> {
        let mut state = GatewayState::new(
            self.bridge.clone(),
            self.config.max_frame_size,
            self.config.instance_id,
            GroupCoordinator::new(self.config.group.clone(), cancel.child_token()),
        )
        .with_cluster_id(cluster_id)
        .with_node_id(self.config.node_id)
        .with_max_topics_per_admin_request(self.config.max_topics_per_admin_request)
        .with_auto_topic_creation(self.config.auto_topic_creation);
        let own = self.config.node_id;
        if let Some(coordination) = self.start_coordination(&state.groups).await? {
            state = state.with_coordination(coordination);
        } else if self.config.brokers.iter().any(|entry| entry.node_id < own) {
            state.groups.set_home(Arc::new(AnotherGateway));
        }
        Ok(state)
    }

    /// Starts coordinating `groups` with the other gateways, when the coordinator log is on. A
    /// failure that a retry can fix is retried for up to [`COORDINATION_STARTUP_LIMIT`], as
    /// `main.rs` retries the bridge's connect.
    async fn start_coordination(
        &self,
        groups: &GroupCoordinator,
    ) -> Result<Option<Arc<Coordination>>> {
        if self.config.coordinator_log == CoordinatorLog::Off {
            return Ok(None);
        }
        let Some(bridge) = &self.bridge else {
            return Err(KafkaProtocolError::InvalidConfig(
                "the coordinator log needs the bridge; set IGGY_KAFKA_BRIDGE_ENABLED=true, or \
                 set IGGY_KAFKA_COORDINATOR_LOG=false"
                    .into(),
            ));
        };
        let give_up = Instant::now() + COORDINATION_STARTUP_LIMIT;
        if self.config.coordinator_log == CoordinatorLog::Preferred
            && bridge.follows_change_log(give_up).await == Some(false)
        {
            if self.config.coordination.offsets_retention.is_some() {
                return Err(KafkaProtocolError::InvalidConfig(
                    "IGGY_KAFKA_OFFSETS_RETENTION_MINUTES needs the coordinator log, which needs \
                     the bridge's Iggy user to read Iggy's metadata change log: grant that user \
                     (IGGY_KAFKA_IGGY_USERNAME) the manage_servers permission, or leave the \
                     variable unset"
                        .into(),
                ));
            }
            warn!(
                "the bridge's Iggy user cannot read Iggy's metadata change log, so this gateway \
                 runs without the coordinator log, as with IGGY_KAFKA_COORDINATOR_LOG=false: \
                 the gateway with the lowest node id coordinates every group. To share the \
                 groups, grant the bridge's Iggy user (IGGY_KAFKA_IGGY_USERNAME) the \
                 manage_servers permission and restart every gateway"
            );
            return Ok(None);
        }
        loop {
            // Its own token, not the drain's: the shutdown hands the groups over before the drain.
            let started = Coordination::start(
                bridge,
                groups.clone(),
                self.config.node_id,
                self.config.coordination,
                CancellationToken::new(),
            )
            .await;
            match started {
                Ok(coordination) => return Ok(Some(coordination)),
                Err(error)
                    if error.is_retriable()
                        && Instant::now() + COORDINATION_STARTUP_RETRY < give_up =>
                {
                    warn!(
                        "cannot set up the coordinator log yet, retrying in \
                         {COORDINATION_STARTUP_RETRY:?}: {error}"
                    );
                    tokio::time::sleep(COORDINATION_STARTUP_RETRY).await;
                }
                Err(error) => return Err(error.into()),
            }
        }
    }

    /// The id set by [`Self::with_cluster_id`], else the one stored in Iggy, else a random one.
    async fn cluster_id(&self) -> Result<ClusterId> {
        if let Some(cluster_id) = &self.cluster_id {
            return Ok(cluster_id.clone());
        }
        let Some(bridge) = &self.bridge else {
            let cluster_id = ClusterId::random();
            info!("no Iggy bridge, so cluster id {cluster_id} lasts only as long as this process");
            return Ok(cluster_id);
        };
        Ok(bridge.load_cluster_id().await?)
    }

    /// Refuses to start when the SASL listeners and the configured authenticator disagree.
    fn check_sasl_wiring(&self, listeners: &[BoundListener]) -> Result<()> {
        let sasl_enabled = listeners
            .iter()
            .any(|listener| listener.config.protocol.uses_sasl());
        if !sasl_enabled && self.authenticator.is_some() {
            // The mirror of the guard below, and the quieter mistake: a verifier attached while no
            // listener runs SASL means every connection is served unauthenticated, with nothing
            // in the log to say so. Refusing to start is the only way that failure is visible.
            return Err(KafkaProtocolError::InvalidConfig(
                "an authenticator is configured but no listener runs SASL; every connection \
                 would be served unauthenticated. Add a SASL_PLAINTEXT or SASL_SSL listener (or \
                 set IGGY_KAFKA_SASL_ENABLED=true), or remove the authenticator"
                    .into(),
            ));
        }
        if sasl_enabled && self.authenticator.is_none() {
            return Err(KafkaProtocolError::InvalidConfig(
                "a listener runs SASL but no authenticator is configured; every client on it \
                 would be rejected. Set IGGY_KAFKA_IGGY_ADDR to the Iggy server that credentials \
                 are verified against, or drop the SASL listener"
                    .into(),
            ));
        }
        Ok(())
    }

    /// Loads the TLS material when a listener needs it, and refuses the combinations in which
    /// something configured would silently go unused.
    fn check_tls_wiring(&self, listeners: &[BoundListener]) -> Result<Option<Arc<TlsState>>> {
        let tls_listener = listeners
            .iter()
            .find(|listener| listener.config.protocol.uses_tls());
        let Some(tls_config) = self.config.tls.clone() else {
            if let Some(listener) = tls_listener {
                return Err(KafkaProtocolError::InvalidConfig(format!(
                    "the {} listener needs a certificate; set IGGY_KAFKA_TLS_CERT_FILE and \
                     IGGY_KAFKA_TLS_KEY_FILE",
                    listener.config.protocol
                )));
            }
            return Ok(None);
        };
        if tls_listener.is_none() {
            // The same mistake the SASL guard catches: material configured and nothing serving
            // it reads as an encrypted listener to whoever set it.
            return Err(KafkaProtocolError::InvalidConfig(
                "TLS is configured but no listener uses it; add an SSL or SASL_SSL listener to \
                 IGGY_KAFKA_LISTENERS, or remove the IGGY_KAFKA_TLS_* settings"
                    .into(),
            ));
        }
        let has_ssl_listener = listeners
            .iter()
            .any(|listener| listener.config.protocol.authenticates_by_certificate());
        if tls_config.client_auth.is_enabled() && !has_ssl_listener {
            return Err(KafkaProtocolError::InvalidConfig(format!(
                "client authentication is '{}' but no SSL listener is configured; it applies to \
                 SSL listeners only, and a SASL_SSL listener asks for no client certificate",
                tls_config.client_auth
            )));
        }
        if tls_config.client_auth.is_enabled()
            && self.principal_resolver.is_none()
            && self.bridge.is_none()
        {
            // A certificate names an Iggy user, and only an Iggy session can say whether that
            // user exists. Admitting the name unchecked would let any certificate from the CA
            // claim any account.
            return Err(KafkaProtocolError::InvalidConfig(
                "the SSL listener maps client certificates to Iggy users, which needs the bridge \
                 to look them up; set IGGY_KAFKA_BRIDGE_ENABLED=true, or set \
                 IGGY_KAFKA_TLS_CLIENT_AUTH=none"
                    .into(),
            ));
        }
        TlsState::load(tls_config).map(|state| Some(Arc::new(state)))
    }

    /// Checks `IGGY_KAFKA_BROKERS` and `IGGY_KAFKA_BROKERS_BY_CLIENT_CIDR` against the listeners.
    fn check_broker_list(&self, listeners: &[BoundListener]) -> Result<()> {
        let configs: Vec<ListenerConfig> = listeners
            .iter()
            .map(|listener| listener.config.clone())
            .collect();
        if !self.config.brokers.is_empty() {
            check_brokers(&self.config.brokers, &configs, self.config.node_id)?;
        }
        check_brokers_by_client_cidr(
            &self.config.brokers_by_client_cidr,
            &self.config.brokers,
            &configs,
            self.config.node_id,
        )
    }

    /// The gateways that the `protocol` listener lists in Metadata, this one at `advertised`.
    fn brokers_of(&self, protocol: SecurityProtocol, advertised: &BrokerAdvertise) -> Arc<Brokers> {
        let node_id = self.config.node_id;
        warn_on_own_entry(&self.config.brokers, protocol, node_id, advertised);
        Arc::new(Brokers {
            node_id: i32::from(node_id),
            peers: peers_of(&self.config.brokers, protocol, node_id),
        })
    }

    /// The endpoint sets the `protocol` listener advertises to clients of each configured
    /// network.
    fn networks_of(&self, protocol: SecurityProtocol) -> Vec<NetworkEndpoints> {
        let networks = endpoints_by_network(
            &self.config.brokers_by_client_cidr,
            protocol,
            self.config.node_id,
        );
        for endpoints in &networks {
            info!(
                brokers = ?endpoints.brokers.listed(&endpoints.broker),
                "{BROKERS_BY_CLIENT_CIDR}: {protocol} listener endpoints for clients in {}",
                endpoints.network
            );
        }
        networks
    }
}

/// Warns when the entry of `brokers` for this gateway's `protocol` listener names another
/// address than the one the listener advertises. Each gateway lists itself at the address it
/// advertises, so its clients and the clients of the other gateways would see two addresses.
fn warn_on_own_entry(
    brokers: &[BrokerEntry],
    protocol: SecurityProtocol,
    node_id: u16,
    advertised: &BrokerAdvertise,
) {
    let Some(entry) = brokers
        .iter()
        .find(|entry| entry.node_id == node_id && entry.serves(protocol))
    else {
        return;
    };
    if entry.host != advertised.host || i32::from(entry.port) != advertised.port {
        warn!(
            "IGGY_KAFKA_BROKERS lists this gateway's {protocol} listener as {}:{}, but it \
             advertises {}:{}",
            entry.host, entry.port, advertised.host, advertised.port
        );
    }
}

/// What a scrape of the metrics reads of a serving gateway.
struct ServingView {
    state: Arc<GatewayState>,
    auth: Arc<SharedAuth>,
    /// Each listener's connection permits.
    connection_limits: Vec<(SecurityProtocol, Arc<Semaphore>)>,
    max_connections: usize,
    max_concurrent_authentications: usize,
    /// Whether an `SSL` listener looks up the Iggy user of each client certificate.
    maps_certificates: bool,
}

#[async_trait]
impl CensusSource for ServingView {
    async fn census(&self) -> Census {
        let listeners = self
            .connection_limits
            .iter()
            .map(|(protocol, permits)| ListenerCensus {
                protocol: *protocol,
                open: self
                    .max_connections
                    .saturating_sub(permits.available_permits()),
                limit: self.max_connections,
            })
            .collect();
        let slots = self.max_concurrent_authentications;
        let in_use = |free: usize| slots.saturating_sub(free);
        let mut pools = Vec::with_capacity(4);
        if self.auth.authenticator.is_some() {
            pools.push(PoolCensus {
                pool: Pool::Authentication,
                used: in_use(self.auth.slots.available_permits()),
                capacity: slots,
            });
        }
        if self.maps_certificates {
            pools.push(PoolCensus {
                pool: Pool::CertificateLookup,
                used: in_use(self.auth.lookup_slots.available_permits()),
                capacity: slots,
            });
        }
        let bridge = self.state.bridge.as_deref();
        // Fetch and Produce use their pools only with a bridge. Without one they answer stubs.
        let produce_memory = bridge.map(|bridge| {
            let (used, capacity) = bridge.fetch_slot_use();
            pools.push(PoolCensus {
                pool: Pool::Fetch,
                used,
                capacity,
            });
            let (waits_used, wait_capacity) = bridge.record_wait_use();
            pools.push(PoolCensus {
                pool: Pool::RecordWait,
                used: waits_used,
                capacity: wait_capacity,
            });
            let (large, memory) = self.state.produce_use();
            pools.push(large);
            memory
        });
        Census {
            listeners,
            pools,
            produce_memory,
            produce_sessions: bridge.map(IggyBridge::produce_sessions),
            groups: self.state.groups.census().await,
            coordinator: self
                .state
                .coordination
                .as_ref()
                .map(|coordination| coordination.census()),
            sends_in_doubt: bridge.map(IggyBridge::sends_in_doubt),
            // The readiness knows it. `Observability::render_metrics` fills it in.
            iggy_reachable: None,
        }
    }
}

/// Everything one listener's accept loop needs, bundled so the loop is one spawnable future.
struct AcceptLoop {
    socket: TcpListener,
    listener: Arc<Listener>,
    config: Arc<GatewayConfig>,
    state: Arc<GatewayState>,
    auth: Arc<SharedAuth>,
    tracker: TaskTracker,
    conn_limiter: Arc<Semaphore>,
    cancel: CancellationToken,
    tls: Option<Arc<TlsState>>,
    observability: Arc<Observability>,
}

/// Accepts on one listener until the cancel token fires. No `accept()` error ends it, because the
/// listener cannot come back without a restart of the gateway, which ends every connection and
/// all group state.
async fn accept_loop(this: AcceptLoop) {
    let mut backoff = AcceptBackoff::default();
    loop {
        let accepted = tokio::select! {
            () = this.cancel.cancelled() => return,
            accepted = this.socket.accept() => accepted,
        };
        if this.cancel.is_cancelled() {
            return;
        }
        match accepted {
            Ok((stream, peer)) => {
                backoff.reset();
                let protocol = this.listener.protocol;
                let Ok(permit) = Arc::clone(&this.conn_limiter).try_acquire_owned() else {
                    this.observability.connection_refused(
                        peer,
                        protocol,
                        this.config.max_connections,
                    );
                    continue;
                };
                this.observability.connection_accepted(protocol);
                if let Err(e) = stream.set_nodelay(true) {
                    warn!(%peer, "TCP_NODELAY failed: {e}");
                }
                if let Err(e) = enable_tcp_keepalive(&stream) {
                    warn!(%peer, "TCP_KEEPALIVE failed: {e}");
                }
                let connection = Connection {
                    peer,
                    listener: Arc::clone(&this.listener),
                    config: Arc::clone(&this.config),
                    state: Arc::clone(&this.state),
                    auth: Arc::clone(&this.auth),
                    cancel: this.cancel.child_token(),
                    tls: this.tls.clone(),
                    observability: Arc::clone(&this.observability),
                };
                drop(this.tracker.spawn(async move {
                    let _permit = permit;
                    serve_connection(stream, connection).await;
                }));
            }
            Err(e) => {
                let Some(delay) = backoff.after(&e) else {
                    debug!(%e, protocol = %this.listener.protocol, "accept failed for one connection, continuing");
                    continue;
                };
                warn!(%e, protocol = %this.listener.protocol, ?delay, "accept failed, retrying");
                tokio::select! {
                    () = this.cancel.cancelled() => return,
                    () = tokio::time::sleep(delay) => {}
                }
            }
        }
    }
}

/// The first wait of [`AcceptBackoff`].
const ACCEPT_BACKOFF_MIN: Duration = Duration::from_millis(10);
/// The longest wait of [`AcceptBackoff`], so the listener takes connections again soon after the
/// error ends.
const ACCEPT_BACKOFF_MAX: Duration = Duration::from_secs(1);

/// The wait before the next `accept()` after an error.
///
/// An error of one pending connection retries at once. Any other error, such as no free file
/// descriptor, waits, and the wait doubles while the errors continue. So an error that lasts
/// neither spins a core nor floods the log.
#[derive(Debug, Default)]
struct AcceptBackoff {
    /// `None` until an error waits, and again after an accept succeeds.
    next: Option<Duration>,
}

impl AcceptBackoff {
    /// How long to wait after `error`. `None` to accept again at once.
    fn after(&mut self, error: &io::Error) -> Option<Duration> {
        if is_connection_accept_error(error) {
            return None;
        }
        let delay = self.next.unwrap_or(ACCEPT_BACKOFF_MIN);
        self.next = Some((delay * 2).min(ACCEPT_BACKOFF_MAX));
        Some(delay)
    }

    const fn reset(&mut self) {
        self.next = None;
    }
}

/// What an accepted socket carries into its own task.
struct Connection {
    peer: SocketAddr,
    listener: Arc<Listener>,
    config: Arc<GatewayConfig>,
    state: Arc<GatewayState>,
    auth: Arc<SharedAuth>,
    cancel: CancellationToken,
    tls: Option<Arc<TlsState>>,
    observability: Arc<Observability>,
}

/// Serves one accepted connection, then counts and logs why it closed.
async fn serve_connection(stream: TcpStream, connection: Connection) {
    let peer = connection.peer;
    let protocol = connection.listener.protocol;
    let observability = Arc::clone(&connection.observability);
    let disconnect = if protocol.uses_tls() {
        serve_tls(stream, connection).await
    } else {
        handle_connection(stream, connection, None).await
    };
    observability.connection_closed(peer, protocol, &disconnect);
}

/// Runs the TLS handshake, names the client certificate's principal on an `SSL` listener, then
/// runs the frame loop.
async fn serve_tls(stream: TcpStream, connection: Connection) -> Disconnect {
    let Some(tls) = connection.tls.clone() else {
        // `check_tls_wiring` refuses to start a TLS listener without material.
        return Disconnect::with_detail(
            CloseCause::InternalError,
            "a TLS listener has no TLS material loaded",
        );
    };
    // Bounded like everything else a connection does before proving who it is: an unfinished
    // handshake holds a `max_connections` permit.
    let bounded_handshake = timeout(
        connection.config.pre_auth_timeout,
        tls.acceptor(connection.listener.protocol).accept(stream),
    );
    let handshake = tokio::select! {
        () = connection.cancel.cancelled() => return Disconnect::new(CloseCause::Shutdown),
        handshake = bounded_handshake => handshake,
    };
    let tls_stream = match handshake {
        Ok(Ok(tls_stream)) => tls_stream,
        // A plaintext client on the TLS port, an untrusted client certificate and a scanner all
        // end here.
        Ok(Err(error)) => return Disconnect::with_detail(CloseCause::TlsHandshakeFailed, error),
        Err(_elapsed) => {
            return Disconnect::with_detail(
                CloseCause::TlsHandshakeFailed,
                "the handshake did not finish within IGGY_KAFKA_PRE_AUTH_TIMEOUT_SECS",
            );
        }
    };
    let certificate_name = if connection.listener.protocol.authenticates_by_certificate() {
        match tls.principal_name(tls_stream.get_ref().1) {
            Ok(name) => name,
            // The CA signed this certificate, so a subject no rule maps is a mapping rule the
            // operator has to fix.
            Err(IdentityError::NoMatchingRule { subject }) => {
                return Disconnect::with_detail(
                    CloseCause::CertificateRejected,
                    format!("subject {subject} matches no principal mapping rule"),
                );
            }
            Err(error) => return Disconnect::with_detail(CloseCause::CertificateRejected, error),
        }
    } else {
        None
    };
    handle_connection(tls_stream, connection, certificate_name).await
}

/// Hand the groups to the other gateways, cancel in-flight connections, close the tracker to new
/// spawns, and wait for tasks to finish, all within `deadline`. The groups go first, so their
/// requests in flight send their clients to the new coordinators. Cancellation is what actually
/// drops idle sockets; `tracker.wait` alone would leave tasks parked in `read_frame` until
/// `idle_timeout`.
async fn drain(
    state: &GatewayState,
    tracker: &TaskTracker,
    cancel: &CancellationToken,
    deadline: Duration,
) {
    // One deadline for every step, so an Iggy node that does not answer the handover cannot keep
    // the connections open past it.
    let until = Instant::now() + deadline;
    state.hand_over_groups(until).await;
    cancel.cancel();
    let _: bool = tracker.close();
    if timeout_at(until, tracker.wait()).await.is_err() {
        warn!(
            ?deadline,
            "shutdown drain deadline exceeded; remaining connection tasks will be dropped with the runtime"
        );
    }
    // Last, since no connection uses the coordinator log any more.
    if timeout_at(until, state.close_coordination()).await.is_err() {
        debug!("the coordinator log clients did not sign out within the shutdown drain deadline");
    }
}

/// Whether an `accept()` error belongs to one pending connection, not to the listener. Linux
/// `accept(2)` returns the network errors of a pending connection, and its manual says to retry
/// them like `EAGAIN`.
fn is_connection_accept_error(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::Interrupted
            | io::ErrorKind::WouldBlock
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionRefused
            | io::ErrorKind::NetworkDown
            | io::ErrorKind::NetworkUnreachable
            | io::ErrorKind::HostUnreachable
    ) || matches!(
        error.raw_os_error(),
        Some(libc::EPROTO | libc::ENOPROTOOPT | libc::EHOSTDOWN | libc::EOPNOTSUPP)
    )
}

fn enable_tcp_keepalive(stream: &TcpStream) -> std::io::Result<()> {
    let sock = socket2::SockRef::from(stream);
    sock.set_keepalive(true)?;
    Ok(())
}

/// Per-connection borrows that every frame's routing needs and none of it changes.
///
/// Bundled rather than passed one by one: the routing decision already takes the mutable SASL
/// state, the header and the body, and four more parameters would put it over the argument limit
/// for no gain in clarity.
struct ConnectionContext<'a> {
    config: &'a GatewayConfig,
    listener: &'a Listener,
    state: &'a GatewayState,
    connection: &'a ConnectionState,
    authenticator: Option<&'a dyn SaslAuthenticator>,
    resolver: Option<&'a dyn PrincipalResolver>,
    auth_slots: &'a Semaphore,
    lookup_slots: &'a Semaphore,
    failed_logins: &'a FailedLoginThrottle,
    peer: &'a SocketAddr,
    cancel: &'a CancellationToken,
}

/// What a close after one request means: its cause, and the reason the log line adds to it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Closing {
    cause: CloseCause,
    reason: Option<&'static str>,
}

impl From<CloseCause> for Closing {
    fn from(cause: CloseCause) -> Self {
        Self {
            cause,
            reason: None,
        }
    }
}

impl From<Closing> for Disconnect {
    fn from(closing: Closing) -> Self {
        closing.reason.map_or_else(
            || Self::new(closing.cause),
            |reason| Self::with_detail(closing.cause, reason),
        )
    }
}

impl Closing {
    /// The disconnect of a close after `req`.
    fn disconnect(self, req: &RequestHeader) -> Disconnect {
        let request = request_name(req);
        match self.reason {
            Some(reason) => Disconnect::with_detail(self.cause, format!("{request}: {reason}")),
            None => Disconnect::with_detail(self.cause, request),
        }
    }
}

/// Decides what one decoded frame earns, advancing `sasl_state` when it authenticates. Also
/// returns what a close of the connection by that answer means.
///
/// Split out of [`handle_connection`] so the loop stays about framing and this stays about the
/// SASL state machine.
async fn route_frame(
    ctx: &ConnectionContext<'_>,
    sasl_state: &mut SaslState,
    principal: &mut Option<AuthenticatedPrincipal>,
    req: &RequestHeader,
    body: Bytes,
) -> (HandleOutcome, Closing) {
    let peer = ctx.peer;

    // The mechanism name lives in the handshake body, and the state machine needs it to decide.
    // Decoding it here keeps `classify` free of wire concerns; a body that will not decode yields
    // `None`, which `classify` already treats as an unsupported mechanism.
    let requested_mechanism = if req.request_api_key == API_KEY_SASL_HANDSHAKE {
        decode_sasl_mechanism(req.request_api_version, body.clone()).ok()
    } else {
        None
    };

    let action = sasl_state.classify(
        req.request_api_key,
        req.request_api_version,
        requested_mechanism.as_deref(),
    );
    match action {
        // Answered here rather than in the stateless dispatch, because it describes the principal
        // this connection authenticated as, which only the connection knows. Gated on the
        // listener naming principals as well as on the key: elsewhere there is no principal, and
        // the key is not advertised, so it falls through to ordinary dispatch and is refused as
        // the unlisted key it is.
        SaslAction::Dispatch
            if ctx.listener.acls_enabled && req.request_api_key == API_KEY_DESCRIBE_ACLS =>
        {
            let (outcome, cause) =
                describe_acls(ctx, principal.as_ref(), req.request_api_version, body);
            (outcome, cause.into())
        }
        SaslAction::Dispatch => {
            let outcome = handle_connection_request(
                ctx.state,
                ctx.connection,
                principal.as_ref(),
                req.request_api_key,
                req.request_api_version,
                body,
            )
            .await;
            // A failed `acks=0` Produce closes by its own outcome, with its own cause.
            (outcome, CloseCause::RequestRefused.into())
        }
        SaslAction::DispatchPreAuthApiVersions => {
            // Counted whatever the answer says. A refusal the client is entitled to retry at a
            // lower version, which is what the KIP-511 downgrade path does, is covered by the
            // allowance rather than exempt from it: spending it only on a usable answer lets a
            // peer repeat a rejected version forever, resetting the pre-authentication read budget
            // on every frame and holding a `max_connections` permit with it.
            sasl_state.count_api_versions_answer();
            // Pre-authentication by construction: no principal exists yet at this point.
            let outcome = handle_connection_request(
                ctx.state,
                ctx.connection,
                None,
                req.request_api_key,
                req.request_api_version,
                body,
            )
            .await;
            (outcome, CloseCause::RequestRefused.into())
        }
        SaslAction::AcceptHandshake(mechanism) => {
            let api_version = req.request_api_version;
            debug!(%peer, %mechanism, api_version, "SASL mechanism negotiated");
            *sasl_state = SaslState::awaiting_token(mechanism, api_version);
            (
                sasl_handshake_outcome(api_version, ERROR_NONE, false),
                CloseCause::RequestRefused.into(),
            )
        }
        SaslAction::RejectMechanism => (
            sasl_handshake_outcome(
                req.request_api_version,
                ERROR_UNSUPPORTED_SASL_MECHANISM,
                true,
            ),
            CloseCause::UnsupportedSaslMechanism.into(),
        ),
        // No schema exists at the version the client asked for, and a body shaped for another
        // version would be misparsed.
        SaslAction::RejectHandshakeVersion | SaslAction::RejectAuthenticateVersion => {
            (HandleOutcome::Close, CloseCause::RequestRefused.into())
        }
        SaslAction::Authenticate => {
            let (outcome, verified) = authenticate_token(ctx, req.request_api_version, body).await;
            match verified {
                // Only a plain `Respond` is success: every refusal path answers with
                // `RespondThenClose`, so the state advances on exactly the accepting branch.
                Ok(verified) if matches!(outcome, HandleOutcome::Respond(_)) => {
                    *sasl_state = SaslState::Authenticated;
                    *principal = Some(verified);
                    (outcome, CloseCause::InternalError.into())
                }
                Ok(_) => (outcome, CloseCause::InternalError.into()),
                Err(closing) => (outcome, closing),
            }
        }
        SaslAction::IllegalState | SaslAction::IllegalStateKeepOpen => {
            debug!(
                %peer,
                api_key = req.request_api_key,
                "request rejected: not legal in this connection's SASL state"
            );
            let outcome = illegal_state_outcome(
                req.request_api_key,
                req.request_api_version,
                matches!(action, SaslAction::IllegalStateKeepOpen),
                ctx.listener.advertisement(),
            );
            (outcome, CloseCause::IllegalSaslState.into())
        }
    }
}

/// `Produce v9`, or `API key 4242` for a key Kafka does not define, for a log line.
fn request_name(req: &RequestHeader) -> String {
    match ApiKey::try_from(req.request_api_key) {
        Ok(key) => format!("{key:?} v{}", req.request_api_version),
        Err(()) => format!(
            "API key {} v{}",
            req.request_api_key, req.request_api_version
        ),
    }
}

/// Serves one accepted connection, plain or TLS, then ends its producer session.
async fn handle_connection<S>(
    stream: S,
    connection: Connection,
    certificate_name: Option<String>,
) -> Disconnect
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    let connection_state = connection.listener.connection_state(connection.peer);
    let bridge = connection.state.bridge.clone();
    let disconnect = serve_frames(stream, connection, certificate_name, &connection_state).await;
    // A producer without a producer id has its Produce session by connection, so it ends here.
    if let Some(bridge) = bridge {
        bridge.end_connection(connection_state.id());
    }
    disconnect
}

/// The frame loop of one accepted connection, until the connection closes. Returns why.
///
/// `certificate_name` is the Iggy username the client certificate mapped to, on an `SSL`
/// listener that verifies certificates. It is resolved against Iggy before the first frame, and
/// a name that resolves to no user closes the connection, so a certificate from the trusted CA
/// never admits a client as an account that does not exist.
async fn serve_frames<S>(
    mut stream: S,
    connection: Connection,
    certificate_name: Option<String>,
    connection_state: &ConnectionState,
) -> Disconnect
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    let Connection {
        peer,
        listener,
        config,
        state,
        auth: shared_auth,
        cancel,
        tls: _,
        observability,
    } = connection;
    debug!(%peer, protocol = %listener.protocol, "connection accepted");

    // A listener without SASL starts every connection already authenticated, so the dispatch
    // path below has one question to ask rather than two.
    let mut sasl_state = if listener.protocol.uses_sasl() {
        SaslState::new()
    } else {
        SaslState::Authenticated
    };
    let ctx = ConnectionContext {
        config: &config,
        listener: &listener,
        state: &state,
        connection: connection_state,
        authenticator: shared_auth.authenticator.as_deref(),
        resolver: shared_auth.resolver.as_deref(),
        auth_slots: &shared_auth.slots,
        lookup_slots: &shared_auth.lookup_slots,
        failed_logins: &shared_auth.failed_logins,
        peer: &peer,
        cancel: &cancel,
    };
    let mut permissions =
        PermissionFollow::new(state.bridge.as_deref(), certificate_name.is_some());
    let mut principal = if let Some(username) = certificate_name {
        match resolve_certificate_principal(&ctx, &username).await {
            Ok(resolved) => Some(resolved),
            Err(disconnect) => return disconnect,
        }
    } else if listener.anonymous_without_principal {
        Some(AuthenticatedPrincipal::anonymous())
    } else {
        None
    };

    loop {
        let frame = match next_frame(&mut stream, &config, &sasl_state, &cancel).await {
            Ok(frame) => frame,
            Err(disconnect) => return disconnect,
        };
        let started = Instant::now();

        // After a v0 handshake, the frame is the bare token, with no request header to parse.
        if sasl_state.awaits_raw_token() {
            if let Err(disconnect) =
                authenticate_raw_token(&ctx, &mut stream, &frame, &mut principal, &mut permissions)
                    .await
            {
                return disconnect;
            }
            sasl_state = SaslState::Authenticated;
            continue;
        }

        let (req, resp_hdr_ver, body) = match decode_request(frame, &peer, connection_state) {
            Ok(decoded) => decoded,
            Err(error) => return Disconnect::from_error(&error),
        };
        let revision = match permissions.apply(principal.as_mut()) {
            Ok(revision) => revision,
            Err(disconnect) => return disconnect,
        };
        let signed_in = principal.is_some();
        let (outcome, closing) =
            route_frame(&ctx, &mut sasl_state, &mut principal, &req, body).await;
        if !signed_in && principal.is_some() {
            permissions.signed_in(revision);
        }
        observability.record_response(req.request_api_key, req.request_api_version, &outcome);
        let next = answer(&mut stream, &config, &req, resp_hdr_ver, outcome, closing).await;
        // Before a graceful close, which waits for the client.
        observability.observe_duration(req.request_api_key, started.elapsed());
        match next {
            Next::Serve => {}
            Next::Close(disconnect) => return disconnect,
            Next::CloseGracefully(disconnect) => {
                close_gracefully(&mut stream, config.write_timeout, &cancel).await;
                return disconnect;
            }
        }
    }
}

/// Verifies the bare token that follows a v0 handshake (KIP-152), and answers it if it is valid.
///
/// `Err` closes the connection. A bare token has no answer that can carry an error, so a broker
/// closes the connection on every failure, and the client reports the close as one.
async fn authenticate_raw_token<S: AsyncWrite + Unpin>(
    ctx: &ConnectionContext<'_>,
    stream: &mut S,
    token: &[u8],
    principal: &mut Option<AuthenticatedPrincipal>,
    permissions: &mut PermissionFollow<'_>,
) -> std::result::Result<(), Disconnect> {
    let revision = permissions.apply(principal.as_mut())?;
    let signed_in = principal.is_some();
    let authenticated = match verify_plain(ctx, token).await {
        TokenCheck::Accepted(authenticated) => authenticated,
        TokenCheck::Rejected => return Err(Disconnect::new(CloseCause::AuthenticationFailed)),
        TokenCheck::Dropped(unchecked) => return Err(unchecked.closing().into()),
    };
    send_raw_token_accepted(stream, ctx.config.write_timeout)
        .await
        .map_err(|error| Disconnect::from_error(&error))?;
    *principal = Some(authenticated);
    if !signed_in {
        permissions.signed_in(revision);
    }
    Ok(())
}

/// Decodes the request header at the start of `frame`. Returns the header, the version of the
/// response header that answers it, and the request body after the header.
fn decode_request(
    frame: Bytes,
    peer: &SocketAddr,
    connection_state: &ConnectionState,
) -> Result<(RequestHeader, i16, Bytes)> {
    if frame.len() < 8 {
        return Err(KafkaWireError::BufferUnderflow {
            needed: 8,
            remaining: frame.len(),
        }
        .into());
    }
    let api_key = i16::from_be_bytes([frame[0], frame[1]]);
    let api_version = i16::from_be_bytes([frame[2], frame[3]]);
    let req_hdr_ver = request_header_version(api_key, api_version);
    let resp_hdr_ver = response_header_version(api_key, api_version);

    // `request_header_version` only ever returns 1 or 2, both of which `RequestHeader`
    // supports, so `decode` cannot fail on the version argument itself; any error here is a
    // malformed header and closes the connection.
    let mut body = frame;
    let mut req = RequestHeader::decode(&mut body, req_hdr_ver)
        .map_err(|e| KafkaWireError::Malformed(e.to_string()))?;

    debug!(
        %peer,
        api_key = req.request_api_key,
        api_version = req.request_api_version,
        correlation_id = req.correlation_id,
        client_id = req.client_id.as_deref().unwrap_or(""),
        "received request"
    );
    connection_state.note_client_id(req.client_id.as_deref());
    // A group request can park for a whole rebalance timeout. `client_id` and the tagged
    // fields are views into the frame, so keeping them would pin the frame for that long
    // after the handler has let go of its own copy.
    req.client_id = None;
    req.unknown_tagged_fields.clear();
    // `RequestHeader::decode` advances `body` past the header fields it consumed via
    // `Buf::advance`, so `body` is already exactly the request payload.
    Ok((req, resp_hdr_ver, body))
}

/// One connection's place on the bridge's [`PermissionBoard`], which the change log keeps.
struct PermissionFollow<'a> {
    board: Option<&'a PermissionBoard>,
    /// The board's revision that the principal's permissions are as new as.
    seen: u64,
    /// Whether the principal is an Iggy user. `ANONYMOUS` names none, so no change applies to it.
    follows: bool,
}

impl<'a> PermissionFollow<'a> {
    fn new(bridge: Option<&'a IggyBridge>, follows: bool) -> Self {
        let board: Option<&PermissionBoard> =
            bridge.map(|bridge| bridge.permission_board().as_ref());
        Self {
            board,
            seen: board.map_or(0, PermissionBoard::revision),
            follows,
        }
    }

    /// Applies to `principal` what the change log said of its Iggy user since the last call. The
    /// board's revision from before that. `Err` when the user was deleted or is no longer
    /// active: the connection then closes, as Iggy ends the sessions of such a user. `Err` too
    /// when the credential cache admitted the connection, and the board does not follow the log
    /// or can have missed a change since that login.
    fn apply(
        &mut self,
        principal: Option<&mut AuthenticatedPrincipal>,
    ) -> std::result::Result<u64, Disconnect> {
        let Some(board) = self.board else {
            return Ok(0);
        };
        let revision = board.revision();
        let Some(principal) = principal.filter(|_| self.follows) else {
            return Ok(revision);
        };
        // The cache matched the password against an earlier login. A password change since then
        // can wait unread in the log while the board does not follow it, or hide in a gap, so the
        // client signs in again. Asked at each request and apart from `seen`, so that no read of
        // the board can move past a gap unseen.
        if principal
            .cached_login
            .is_some_and(|login| !board.follows() || board.missed_changes_since(login))
        {
            return Err(Disconnect::with_detail(
                CloseCause::ReauthenticationRequired,
                format!("user {}", principal.username),
            ));
        }
        match board.changed_since(principal.user, &principal.username, &mut self.seen) {
            Some(UserAccess::Active(grants)) => {
                principal.permissions = grants.permissions;
                principal.topic_reads = grants.topic_reads;
                principal.permissions_known = true;
            }
            Some(UserAccess::Revoked) => {
                return Err(Disconnect::with_detail(
                    CloseCause::UserRevoked,
                    format!("user {}", principal.username),
                ));
            }
            None => {}
        }
        // The read at login failed. No revoke of a user of that name came since, so the newest
        // active one is the user that signed in.
        if principal.user.is_none()
            && !principal.permissions_known
            && let Some((user, grants)) = board.active_user(&principal.username)
        {
            principal.user = Some(user);
            principal.permissions = grants.permissions;
            principal.topic_reads = grants.topic_reads;
            principal.permissions_known = true;
        }
        Ok(revision)
    }

    /// A login set the principal. Changes after `revision`, from before the login, apply to it,
    /// so a change while the login ran does too.
    const fn signed_in(&mut self, revision: u64) {
        self.follows = true;
        self.seen = revision;
    }
}

/// Looks up the Iggy user a client certificate named, within the pre-authentication budget.
///
/// `Err` closes the connection. Unlike a SASL refusal there is no response to shape: the client
/// has sent nothing yet, and a certificate the CA signed for an account that does not exist is a
/// provisioning mistake the gateway's log reports, not something the client can correct.
async fn resolve_certificate_principal(
    ctx: &ConnectionContext<'_>,
    username: &str,
) -> std::result::Result<AuthenticatedPrincipal, Disconnect> {
    let peer = ctx.peer;
    let Some(resolver) = ctx.resolver else {
        // Unreachable: `check_tls_wiring` refuses to start in this combination. Fail closed
        // anyway, since the alternative is admitting an unverified identity.
        return Err(Disconnect::with_detail(
            CloseCause::InternalError,
            "a client certificate named a principal but nothing can look it up",
        ));
    };
    // The lookup is an Iggy call per handshake, so it is bounded like a SASL login, but in slots
    // of its own: it costs no password hash.
    let lookup = within_auth_budget(ctx, ctx.lookup_slots, |slot| async move {
        let _slot = slot;
        resolver.resolve(username).await
    });
    let outcome = tokio::select! {
        () = ctx.cancel.cancelled() => return Err(Disconnect::new(CloseCause::Shutdown)),
        outcome = lookup => outcome,
    };
    let unchecked = match outcome {
        Ok(Ok(principal)) => {
            debug!(%peer, username, "client certificate authenticated");
            return Ok(principal);
        }
        // The certificate chained to the trusted CA, so this is an account the operator meant to
        // exist, or a mapping rule that produced the wrong name.
        Ok(Err(AuthError::Rejected)) => {
            return Err(Disconnect::with_detail(
                CloseCause::CertificateRejected,
                format!("no active Iggy user {username}"),
            ));
        }
        Ok(Err(AuthError::Unavailable)) => Unchecked::IggyUnreachable,
        Ok(Err(AuthError::Unconfirmed)) => Unchecked::Unconfirmed,
        Err(unchecked) => unchecked,
    };
    Err(Disconnect::with_detail(
        CloseCause::AuthenticationDropped,
        format!(
            "could not look up the certificate's Iggy user {username}: {}",
            unchecked.reason()
        ),
    ))
}

/// Verifies a `SaslAuthenticate` token and answers it.
///
/// Every failure answers with the same code and the same message. A malformed token, an unknown
/// user, a wrong password and an unreachable Iggy are indistinguishable to the client on purpose;
/// the gateway's own log carries the difference.
async fn authenticate_token(
    ctx: &ConnectionContext<'_>,
    api_version: i16,
    body: Bytes,
) -> (
    HandleOutcome,
    std::result::Result<AuthenticatedPrincipal, Closing>,
) {
    let peer = ctx.peer;
    let failed = || {
        (
            sasl_authenticate_outcome(api_version, ERROR_SASL_AUTHENTICATION_FAILED, true),
            Err(CloseCause::AuthenticationFailed.into()),
        )
    };
    let Ok(auth_bytes) = decode_sasl_auth_bytes(api_version, body) else {
        debug!(%peer, "malformed SaslAuthenticate token");
        return failed();
    };
    match verify_plain(ctx, &auth_bytes).await {
        TokenCheck::Accepted(authenticated) => (
            sasl_authenticate_outcome(api_version, ERROR_NONE, false),
            Ok(authenticated),
        ),
        // A rejection is the client's problem and is terminal, so it earns a parseable 58.
        TokenCheck::Rejected => failed(),
        // Kafka clients treat 58 as fatal and surface it to the application, so answering with it
        // would turn a momentary Iggy blip, an overload or a throttle into a permanent
        // authentication error for credentials that may be correct. Closing without a body reads
        // as a transport failure instead, which is retriable, and still tells the client nothing
        // about whether the account exists.
        TokenCheck::Dropped(unchecked) => (HandleOutcome::Close, Err(unchecked.closing())),
    }
}

/// What a PLAIN token earned.
enum TokenCheck {
    Accepted(AuthenticatedPrincipal),
    /// The token is malformed, or Iggy rejected its credentials.
    Rejected,
    /// Nothing proves that the credentials are wrong.
    Dropped(Unchecked),
}

/// Why credentials or a certificate's user could not be checked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Unchecked {
    /// The peer is throttled after a rejected login.
    Throttled,
    /// No check slot came free within `IGGY_KAFKA_PRE_AUTH_TIMEOUT_SECS`.
    NoSlot,
    /// The check did not end within `IGGY_KAFKA_PRE_AUTH_TIMEOUT_SECS`.
    TimedOut,
    /// One node rejected the credentials, and no second node confirmed it.
    Unconfirmed,
    IggyUnreachable,
    Shutdown,
}

impl Unchecked {
    const fn reason(self) -> &'static str {
        match self {
            Self::Throttled => "the peer is throttled after a rejected login",
            Self::NoSlot => {
                "no check slot came free within IGGY_KAFKA_PRE_AUTH_TIMEOUT_SECS; see \
                 IGGY_KAFKA_MAX_CONCURRENT_AUTHENTICATIONS"
            }
            Self::TimedOut => "the check did not end within IGGY_KAFKA_PRE_AUTH_TIMEOUT_SECS",
            Self::Unconfirmed => {
                "one Iggy node rejected the credentials, and no second node confirmed it"
            }
            Self::IggyUnreachable => "Iggy is unreachable",
            Self::Shutdown => "the gateway shuts down",
        }
    }

    /// The close of the connection: a shutdown logs as one, at debug.
    const fn closing(self) -> Closing {
        match self {
            Self::Shutdown => Closing {
                cause: CloseCause::Shutdown,
                reason: None,
            },
            Self::Throttled
            | Self::NoSlot
            | Self::TimedOut
            | Self::Unconfirmed
            | Self::IggyUnreachable => Closing {
                cause: CloseCause::AuthenticationDropped,
                reason: Some(self.reason()),
            },
        }
    }
}

/// Verifies the PLAIN token `auth_bytes` against Iggy, within the pre-authentication budget. Both
/// token framings come here: a `SaslAuthenticate` request, and a bare frame after a v0 handshake.
async fn verify_plain(ctx: &ConnectionContext<'_>, auth_bytes: &[u8]) -> TokenCheck {
    let peer = ctx.peer;
    let Some(authenticator) = ctx.authenticator else {
        // Unreachable: `run` refuses to start in this combination. Fail closed anyway, since the
        // alternative is admitting an unauthenticated connection.
        error!(%peer, "SASL is enabled but no authenticator is configured");
        return TokenCheck::Rejected;
    };
    let Ok(credentials) = parse_plain(auth_bytes) else {
        debug!(%peer, "malformed PLAIN initial response");
        return TokenCheck::Rejected;
    };

    // Checked before a slot is taken, so a throttled peer costs neither a slot nor a hash. Not a
    // rejection, for the same reason that an overload is not one: a correct password retried
    // after the delay must still get through.
    if ctx.failed_logins.is_blocked(peer.ip()) {
        return TokenCheck::Dropped(Unchecked::Throttled);
    }

    // The connection loop only watches the shutdown token between frames, so a verification in
    // flight has to watch it here or a drain waits out the whole budget.
    let verified = tokio::select! {
        () = ctx.cancel.cancelled() => return TokenCheck::Dropped(Unchecked::Shutdown),
        verified = within_auth_budget(ctx, ctx.auth_slots, |slot| {
            authenticator.authenticate(&credentials, slot)
        }) => verified,
    };
    // Overloaded or timed out. Nothing here says the credentials were wrong.
    let result = match verified {
        Ok(result) => result,
        Err(unchecked) => return TokenCheck::Dropped(unchecked),
    };

    match result {
        Ok(authenticated) => {
            debug!(%peer, "SASL authentication succeeded");
            ctx.failed_logins.record_success(peer.ip());
            TokenCheck::Accepted(authenticated)
        }
        Err(AuthError::Rejected) => {
            debug!(%peer, "SASL authentication rejected");
            ctx.failed_logins.record_rejection(peer.ip());
            TokenCheck::Rejected
        }
        Err(AuthError::Unconfirmed) => {
            debug!(%peer, "one Iggy node rejected SASL authentication, and no other confirmed it");
            ctx.failed_logins.record_rejection(peer.ip());
            TokenCheck::Dropped(Unchecked::Unconfirmed)
        }
        Err(AuthError::Unavailable) => TokenCheck::Dropped(Unchecked::IggyUnreachable),
    }
}

/// Answers an accepted bare token with [`RAW_TOKEN_ACCEPTED`].
async fn send_raw_token_accepted<S: AsyncWrite + Unpin>(
    stream: &mut S,
    write_timeout: Duration,
) -> Result<()> {
    // The flush matters on TLS, for the same reason as in `send_response`.
    let write = async {
        stream.write_all(&RAW_TOKEN_ACCEPTED).await?;
        stream.flush().await
    };
    timeout(write_timeout, write)
        .await
        .map_err(|_| FrameTimeout::Write.into_io())??;
    Ok(())
}

/// Answers `DescribeAcls` from the permissions captured when this connection authenticated.
///
/// Only reachable on a listener that names principals: elsewhere the key is not advertised and
/// falls through to ordinary dispatch, which refuses it. On a SASL listener the SASL gate refuses
/// every key but one before a principal exists, and every other such listener starts each
/// connection with a principal, anonymous when no certificate named one. A missing principal
/// is therefore a gateway fault.
fn describe_acls(
    ctx: &ConnectionContext<'_>,
    principal: Option<&AuthenticatedPrincipal>,
    api_version: i16,
    body: Bytes,
) -> (HandleOutcome, CloseCause) {
    let peer = ctx.peer;
    let Some(principal) = principal else {
        // `error!` rather than `debug!` on purpose, unlike every other refusal here: reaching
        // this means the routing guards above disagree with each other, which is a gateway
        // fault and not something a client can provoke.
        error!(%peer, "DescribeAcls reached a connection with no authenticated principal");
        // Not `encode_error_for_key`: key 29 is absent from `SUPPORTED_RANGES`, so that helper
        // always returns `Close` here and the code would read as if it answers when it cannot.
        return (
            respond_describe_acls_error(api_version, ERROR_ILLEGAL_SASL_STATE, true),
            CloseCause::InternalError,
        );
    };
    (
        describe_acls_for(peer, principal, api_version, body),
        CloseCause::RequestRefused,
    )
}

/// [`describe_acls`] for the `principal` of the connection.
fn describe_acls_for(
    peer: &SocketAddr,
    principal: &AuthenticatedPrincipal,
    api_version: i16,
    body: Bytes,
) -> HandleOutcome {
    // The firewall table cannot cover this key: it is kept out of `SUPPORTED_RANGES` on purpose,
    // so the advertised range would otherwise be enforced only by whatever `kafka_protocol`'s
    // schema happens to accept. A crate bump adding v4 would start answering v4 while ApiVersions
    // still says 3, which is exactly what the sibling SASL keys pin explicitly against.
    if !SASL_ADVERTISED_DESCRIBE_ACLS_VERSIONS.contains(&api_version) {
        debug!(%peer, api_version, "DescribeAcls version outside the advertised range");
        return HandleOutcome::Close;
    }
    if !principal.permissions_known {
        // The permission read failed after a successful login, so this connection holds no real
        // answer. Reporting the empty fallback would tell an operator the principal has no access,
        // which is a different statement from "we could not find out".
        warn!(%peer, "DescribeAcls asked on a connection whose permissions were never read");
        return respond_describe_acls_error(api_version, ERROR_UNKNOWN_SERVER_ERROR, false);
    }
    match decode_acl_filter(api_version, body) {
        Ok(filter) => describe_acls_outcome(
            api_version,
            &principal.username,
            &principal.permissions,
            &filter,
        ),
        Err(error) => {
            debug!(%peer, %error, "failed to decode DescribeAcls filter");
            // Kept open: a client that sent one bad filter may send a good one.
            respond_describe_acls_error(api_version, ERROR_INVALID_REQUEST, false)
        }
    }
}

/// Waits for one of `slots`, then runs `work` holding it, each within the pre-authentication
/// budget. `None` means a budget ran out.
///
/// Two budgets rather than one shared deadline. The wait needs its own bound so a queued
/// connection cannot hold a `max_connections` permit for as long as the backlog takes to drain,
/// which is the invariant `pre_auth_timeout` is documented to enforce. The work's budget starts
/// once the slot is held, because cutting it short does not stop the call it started inside Iggy:
/// work that inherited whatever the queue left of a shared deadline would be abandoned mid-hash
/// and hand its slot to the next one while Iggy is still working.
async fn within_auth_budget<'a, T, Work, Fut>(
    ctx: &ConnectionContext<'a>,
    slots: &'a Semaphore,
    work: Work,
) -> std::result::Result<T, Unchecked>
where
    Work: FnOnce(SemaphorePermit<'a>) -> Fut,
    Fut: Future<Output = T>,
{
    let budget = ctx.config.pre_auth_timeout;
    // The close of the connection reports these at warn, as `authentication_dropped`.
    let Ok(acquired) = timeout(budget, slots.acquire()).await else {
        return Err(Unchecked::NoSlot);
    };
    // Acquire fails only once the semaphore is closed, which this gateway never does.
    let Ok(slot) = acquired else {
        error!(peer = %ctx.peer, "authentication slots unavailable");
        return Err(Unchecked::NoSlot);
    };
    timeout(budget, work(slot))
        .await
        .map_err(|_| Unchecked::TimedOut)
}

/// Answers a request that is well-formed but not legal in this connection's SASL state.
///
/// `keep_open` marks the one case a real broker does not treat as fatal: a SASL request arriving
/// on a connection that already authenticated.
///
/// The version is checked ahead of the encoders rather than left to fail inside one. A SASL key
/// asked for above the version this gateway accepts has no response schema to answer in, so
/// `keep_open` cannot hold there: a body shaped for another version would be misparsed, the same
/// reason [`SaslAction::RejectHandshakeVersion`] closes rather than clamping.
fn illegal_state_outcome(
    api_key: i16,
    api_version: i16,
    keep_open: bool,
    advertisement: Advertisement,
) -> HandleOutcome {
    match api_key {
        API_KEY_SASL_HANDSHAKE if (0..=SASL_HANDSHAKE_VERSION).contains(&api_version) => {
            sasl_handshake_outcome(api_version, ERROR_ILLEGAL_SASL_STATE, !keep_open)
        }
        API_KEY_SASL_AUTHENTICATE if (0..=SASL_AUTHENTICATE_MAX_VERSION).contains(&api_version) => {
            sasl_authenticate_outcome(api_version, ERROR_ILLEGAL_SASL_STATE, !keep_open)
        }
        // `encode_error_for_key` consults the firewall table, and this key is deliberately absent
        // from it, so routing through there would answer an unauthenticated client with a bodyless
        // close while the unreachable guard above is the one that speaks. Answer it directly.
        API_KEY_DESCRIBE_ACLS
            if advertisement.acls
                && SASL_ADVERTISED_DESCRIBE_ACLS_VERSIONS.contains(&api_version) =>
        {
            respond_describe_acls_error(api_version, ERROR_ILLEGAL_SASL_STATE, !keep_open)
        }
        API_KEY_SASL_HANDSHAKE | API_KEY_SASL_AUTHENTICATE => HandleOutcome::Close,
        API_KEY_DESCRIBE_ACLS if advertisement.acls => HandleOutcome::Close,
        _ => encode_error_for_key(
            api_key,
            api_version,
            ERROR_ILLEGAL_SASL_STATE,
            advertisement,
        ),
    }
}

/// The next frame of a connection in `sasl_state`. `Err` ends the connection: a shutdown, the
/// client's close, a timeout or a frame that breaks the framing.
async fn next_frame<S: AsyncRead + Unpin>(
    stream: &mut S,
    config: &GatewayConfig,
    sasl_state: &SaslState,
    cancel: &CancellationToken,
) -> std::result::Result<Bytes, Disconnect> {
    let authenticated = sasl_state.is_authenticated();
    let idle_timeout = if authenticated {
        config.idle_timeout
    } else {
        config.pre_auth_timeout
    };
    // A bare token gets the cap of a token, so the reader never buffers more than one holds.
    let max_frame_size = if sasl_state.awaits_raw_token() {
        MAX_SASL_AUTH_BYTES
    } else {
        config.max_frame_size
    };
    let read = tokio::select! {
        () = cancel.cancelled() => return Err(Disconnect::new(CloseCause::Shutdown)),
        read = read_frame(stream, max_frame_size, idle_timeout, config.read_timeout) => read,
    };
    read.map_err(|error| match Disconnect::from_error(&error) {
        idle if idle.cause() == CloseCause::IdleTimeout && !authenticated => {
            Disconnect::with_detail(
                CloseCause::IdleTimeout,
                "no request within IGGY_KAFKA_PRE_AUTH_TIMEOUT_SECS before authentication",
            )
        }
        disconnect => disconnect,
    })
}

/// What a connection does after it answered a request.
enum Next {
    Serve,
    Close(Disconnect),
    /// Close after the client read the response: see [`close_gracefully`].
    CloseGracefully(Disconnect),
}

/// Writes the response of a [`HandleOutcome`], if it has one. `closing` says what a close by the
/// outcome means. A failed write closes for its own error.
async fn answer<S: AsyncWrite + Unpin>(
    stream: &mut S,
    config: &GatewayConfig,
    req: &RequestHeader,
    resp_hdr_ver: i16,
    outcome: HandleOutcome,
    closing: Closing,
) -> Next {
    let (body, then) = match outcome {
        // Produce with acks=0: the wire protocol forbids a response.
        HandleOutcome::NoResponse => return Next::Serve,
        // An unsupported key or version, or no encodable response shape at the requested
        // version: all chosen by the client. The disconnect log rate-limits the warning, so a
        // version-probing client or a port scanner cannot flood it.
        HandleOutcome::Close => return Next::Close(closing.disconnect(req)),
        HandleOutcome::UnacknowledgedProduceFailed => {
            return Next::Close(Disconnect::with_detail(
                CloseCause::UnacknowledgedProduceFailed,
                request_name(req),
            ));
        }
        HandleOutcome::Respond(body) => (body, Next::Serve),
        HandleOutcome::RespondThenClose(body) => {
            (body, Next::CloseGracefully(closing.disconnect(req)))
        }
    };
    match send_response(
        stream,
        req.correlation_id,
        resp_hdr_ver,
        body,
        config.write_timeout,
    )
    .await
    {
        Ok(()) => then,
        Err(error) => Next::Close(Disconnect::from_error(&error)),
    }
}

/// Sends FIN, then discards input until the peer closes, `budget` runs out or shutdown begins.
///
/// Dropping a socket with unread bytes in its receive queue makes Linux send RST instead of FIN,
/// and an RST lets the peer discard the response this close follows before its client reads it.
/// A real broker closes an authentication failure gracefully for the same reason. On a TLS
/// stream the shutdown also sends `close_notify` first.
async fn close_gracefully<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    budget: Duration,
    cancel: &CancellationToken,
) {
    let mut discard = [0u8; 4096];
    let drain_input = async {
        if stream.shutdown().await.is_err() {
            return;
        }
        while let Ok(read) = stream.read(&mut discard).await {
            if read == 0 {
                break;
            }
        }
    };
    tokio::select! {
        () = cancel.cancelled() => {}
        _ = timeout(budget, drain_input) => {}
    }
}

/// Response header size for a given header version: v0 is `correlation_id` only (4 bytes); v1
/// adds an empty tagged-fields byte (5 bytes). Kept inline rather than through
/// `kafka_protocol::messages::ResponseHeader` - that type's `Encodable` impl needs its own
/// `BytesMut` allocation, defeating the single-allocation framing this function exists for.
const fn response_header_size(header_version: i16) -> usize {
    if header_version >= 1 { 5 } else { 4 }
}

/// Write a single length-prefixed Kafka frame using one allocation.
/// Avoids the separate header-encode + payload-concat + length-prefix allocations.
async fn send_response<S: AsyncWrite + Unpin>(
    stream: &mut S,
    correlation_id: i32,
    header_version: i16,
    body: Bytes,
    write_timeout: Duration,
) -> Result<()> {
    let header_size = response_header_size(header_version);
    let payload_size = header_size + body.len();
    let payload_len_i32 =
        i32::try_from(payload_size).map_err(|_| KafkaWireError::FrameTooLarge {
            max_bytes: i32::MAX as usize,
            actual_bytes: payload_size,
        })?;
    let mut prefix = BytesMut::with_capacity(4 + header_size);
    prefix.put_i32(payload_len_i32);
    prefix.put_i32(correlation_id);
    if header_version >= 1 {
        prefix.put_u8(0); // empty tagged fields
    }
    let mut frame = prefix.freeze().chain(body);
    // The flush matters on TLS: the stream reports a write done once rustls holds the record,
    // and the tail of a large response would otherwise sit unsent until the next write.
    let write = async {
        stream.write_all_buf(&mut frame).await?;
        stream.flush().await
    };
    timeout(write_timeout, write)
        .await
        .map_err(|_| FrameTimeout::Write.into_io())??;
    Ok(())
}

/// Read one length-prefixed Kafka frame from `stream`.
///
/// # Errors
///
/// Returns an error on timeout, invalid length, or I/O failure.
pub async fn read_frame<S: AsyncRead + Unpin>(
    stream: &mut S,
    max_frame_size: usize,
    idle_timeout: Duration,
    read_timeout: Duration,
) -> Result<bytes::Bytes> {
    let mut len_buf = [0u8; 4];
    // Idle: bounded wait for the client to start the next frame (or EOF).
    match timeout(idle_timeout, stream.read_exact(&mut len_buf)).await {
        Ok(Ok(_)) => {}
        Ok(Err(e)) => return Err(e.into()),
        Err(_) => return Err(FrameTimeout::Idle.into_io().into()),
    }

    let frame_len_i32 = i32::from_be_bytes(len_buf);
    if frame_len_i32 <= 0 {
        return Err(KafkaWireError::InvalidFrameLength(frame_len_i32).into());
    }
    #[expect(
        clippy::cast_sign_loss,
        reason = "the check above returns for every `frame_len_i32 <= 0`, and a positive `i32` \
                  fits `usize` on the 32-bit and 64-bit targets of this crate"
    )]
    let frame_len = frame_len_i32 as usize;
    if frame_len > max_frame_size {
        return Err(KafkaWireError::FrameTooLarge {
            max_bytes: max_frame_size,
            actual_bytes: frame_len,
        }
        .into());
    }

    // In-flight: read_timeout applies only after the length prefix is complete.
    let deadline = tokio::time::Instant::now() + read_timeout;
    // Reserve incrementally, one chunk ahead of what's actually been received, instead of
    // BytesMut::with_capacity(frame_len) up front - frame_len comes straight from the wire
    // (bounded only by max_frame_size), so an attacker who sends a valid length prefix and
    // then no body would otherwise force a full max_frame_size allocation per connection
    // before a single body byte arrives (same amplification class as PREALLOC_HINT).
    let mut data = BytesMut::with_capacity(frame_len.min(READ_CHUNK));
    while data.len() < frame_len {
        let remaining = frame_len - data.len();
        let chunk = remaining.min(READ_CHUNK);
        data.reserve(chunk);
        // `.limit(chunk)` bounds how much of BytesMut's spare capacity read_buf may fill,
        // so a single OS read still can't consume bytes belonging to the next pipelined
        // frame - the same guarantee the old resize()+read() approach had - but without
        // pre-zeroing the chunk first, since read_buf only writes into its own spare
        // capacity via chunk_mut() rather than requiring pre-initialized memory.
        match timeout_at(deadline, stream.read_buf(&mut (&mut data).limit(chunk))).await {
            Err(_) => return Err(FrameTimeout::Read.into_io().into()),
            Ok(Ok(0)) => {
                return Err(
                    io::Error::new(io::ErrorKind::UnexpectedEof, "connection closed").into(),
                );
            }
            Ok(Err(e)) => return Err(e.into()),
            Ok(Ok(_)) => {}
        }
    }
    Ok(data.freeze())
}

/// Initializes the global tracing subscriber with a non-blocking stdout writer.
///
/// The default `tracing_subscriber::fmt()` writer is `io::Stdout`, a `LineWriter` behind a
/// `ReentrantLock` - one global lock acquisition and one blocking `write(2)` per log line,
/// serialized across every worker in the runtime. A client looping malformed request bodies on
/// one connection that stays open (decode failures never disconnect) has no rate limit on how
/// often that write happens; at scale it becomes the throughput ceiling for the whole gateway,
/// including well-behaved connections. `tracing_appender::non_blocking` moves the write onto a
/// dedicated thread behind a bounded queue (same pattern as `core/server_common/src/log/logger.rs`).
///
/// Returns the [`WorkerGuard`]; it must be held for the lifetime of `main` (dropping it stops the
/// worker thread and any buffered-but-unflushed log lines are lost) - see `main.rs`.
pub fn init_tracing() -> WorkerGuard {
    // `EnvFilter::new` drops a directive it cannot parse, and `iggy=warn` always parses, so one
    // typo in `RUST_LOG` would otherwise leave every other target with no output at all.
    let rust_log = std::env::var("RUST_LOG").ok();
    let (filter, rejected) = match EnvFilter::try_new(sdk_quieted_filter(rust_log.as_deref())) {
        Ok(filter) => (filter, None),
        Err(error) => (EnvFilter::new(sdk_quieted_filter(None)), Some(error)),
    };
    let (non_blocking_stdout, guard) = tracing_appender::non_blocking(io::stdout());
    if let Err(e) = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(non_blocking_stdout)
        .try_init()
    {
        error!("failed to initialize tracing: {e}");
    }
    if let Some(error) = rejected {
        warn!(%error, "RUST_LOG is invalid; logging at the default level instead");
    }
    guard
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "test code discards the results that it does not assert on"
)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::time::Duration;

    use tokio::time::advance;

    use super::{
        AuthenticatedPrincipal, CloseCause, Closing, Disconnect, PermissionBoard, PermissionFollow,
        Unchecked, UserAccess, sdk_quieted_filter,
    };
    use crate::auth::{Grants, UserKey};
    use crate::protocol::acl::PrincipalPermissions;

    const ALICE: UserKey = UserKey {
        user_id: 7,
        created_at: 1_000,
    };

    /// Longer than any test runs.
    const TEST_RUN: Duration = Duration::from_hours(1);

    fn alice(cached_login: Option<u64>) -> AuthenticatedPrincipal {
        AuthenticatedPrincipal {
            username: "alice".to_owned(),
            user: Some(ALICE),
            permissions: PrincipalPermissions::default(),
            topic_reads: Arc::default(),
            permissions_known: true,
            cached_login,
        }
    }

    /// The place on `board` of a connection whose principal signed in, as of revision `seen`.
    fn follow(board: &PermissionBoard, seen: u64) -> PermissionFollow<'_> {
        PermissionFollow {
            board: Some(board),
            seen,
            follows: true,
        }
    }

    /// A board that holds `alice` and follows the change log for `period` from now.
    fn board_following_for(period: Duration) -> PermissionBoard {
        let board = PermissionBoard::default();
        board.show_user(ALICE, "alice", UserAccess::Active(Grants::default()));
        board.show_following_for(period);
        board
    }

    /// A gap in the change log can hide a password change. A connection that the credential cache
    /// admitted signs in again. One whose password Iggy checked stays, as before.
    #[test]
    fn given_a_gap_in_the_log_should_close_only_the_connections_that_the_cache_admitted() {
        let board = board_following_for(TEST_RUN);
        let login = board.revision();
        let (mut cached, mut checked) = (alice(Some(login)), alice(None));
        let (mut cached_follow, mut checked_follow) =
            (follow(&board, login), follow(&board, login));
        let before_the_gap = cached_follow.apply(Some(&mut cached));

        board.show_current_state(HashMap::from([(
            ALICE,
            ("alice".to_owned(), UserAccess::Active(Grants::default())),
        )]));
        let after_the_gap = cached_follow.apply(Some(&mut cached));

        assert!(before_the_gap.is_ok());
        assert_eq!(
            after_the_gap.map_err(|disconnect| disconnect.cause()).err(),
            Some(CloseCause::ReauthenticationRequired)
        );
        assert!(
            checked_follow.apply(Some(&mut checked)).is_ok(),
            "Iggy checked its password"
        );
    }

    /// The board can find a gap between two reads of one request. The place of the connection on
    /// the board then moves past the gap, and the connection still signs in again at its next
    /// request.
    #[test]
    fn given_a_connection_that_looked_past_a_gap_should_still_close_it() {
        let board = board_following_for(TEST_RUN);
        let login = board.revision();
        let mut cached = alice(Some(login));
        board.show_current_state(HashMap::from([(
            ALICE,
            ("alice".to_owned(), UserAccess::Active(Grants::default())),
        )]));
        let mut past_the_gap = follow(&board, board.revision());

        let next_request = past_the_gap.apply(Some(&mut cached));

        assert_eq!(
            next_request.map_err(|disconnect| disconnect.cause()).err(),
            Some(CloseCause::ReauthenticationRequired)
        );
    }

    /// A read of the current state that fails, or a bridge that stops reading the log, leaves
    /// the board without the changes from then on. The connections that the cache admitted do
    /// not wait for a read that may never come.
    #[test]
    fn given_a_board_that_lost_the_log_should_close_the_connections_that_the_cache_admitted() {
        let board = board_following_for(TEST_RUN);
        let login = board.revision();
        let (mut cached, mut checked) = (alice(Some(login)), alice(None));
        let (mut cached_follow, mut checked_follow) =
            (follow(&board, login), follow(&board, login));

        board.show_lost_log();

        assert_eq!(
            cached_follow
                .apply(Some(&mut cached))
                .map_err(|disconnect| disconnect.cause())
                .err(),
            Some(CloseCause::ReauthenticationRequired)
        );
        assert!(
            checked_follow.apply(Some(&mut checked)).is_ok(),
            "Iggy checked its password"
        );
    }

    /// The follower's node answers behind its position, or its reads time out. No read reaches
    /// the end of the log, and the board stops following without a gap. A password change can
    /// wait unread in the log meanwhile, so a connection that the cache admitted signs in again
    /// at its next request. One whose password Iggy checked stays, as before.
    #[tokio::test(start_paused = true)]
    async fn given_a_board_whose_last_read_to_the_end_is_old_should_close_the_connections_that_the_cache_admitted()
     {
        let board = board_following_for(Duration::from_secs(2));
        let login = board.revision();
        let (mut cached, mut checked) = (alice(Some(login)), alice(None));
        let (mut cached_follow, mut checked_follow) =
            (follow(&board, login), follow(&board, login));
        let while_following = cached_follow.apply(Some(&mut cached));

        advance(Duration::from_secs(3)).await;
        let once_old = cached_follow.apply(Some(&mut cached));

        assert!(while_following.is_ok());
        assert!(
            !board.missed_changes_since(login),
            "no gap, only no read to the end"
        );
        assert_eq!(
            once_old.map_err(|disconnect| disconnect.cause()).err(),
            Some(CloseCause::ReauthenticationRequired)
        );
        assert!(
            checked_follow.apply(Some(&mut checked)).is_ok(),
            "Iggy checked its password"
        );
    }

    /// The log line of an unchecked login says why. A shutdown is not a fault, so it counts and
    /// logs as one.
    #[test]
    fn given_an_unchecked_login_should_close_with_its_reason() {
        for unchecked in [
            Unchecked::Throttled,
            Unchecked::NoSlot,
            Unchecked::TimedOut,
            Unchecked::Unconfirmed,
            Unchecked::IggyUnreachable,
        ] {
            let disconnect = Disconnect::from(unchecked.closing());
            assert_eq!(disconnect.cause(), CloseCause::AuthenticationDropped);
            assert_eq!(disconnect.detail(), Some(unchecked.reason()));
        }
        assert_eq!(
            Unchecked::Shutdown.closing(),
            Closing::from(CloseCause::Shutdown)
        );
    }

    #[test]
    fn given_no_rust_log_should_quiet_the_sdk() {
        assert_eq!(
            sdk_quieted_filter(None),
            "info,iggy=warn,iggy_gateway_kafka=info"
        );
        assert_eq!(
            sdk_quieted_filter(Some("")),
            "info,iggy=warn,iggy_gateway_kafka=info"
        );
    }

    #[test]
    fn given_a_rust_log_should_still_quiet_the_sdk() {
        // The whole point: reading RUST_LOG verbatim dropped the credential-disclosure control on
        // every run command this repository's own docs give.
        assert_eq!(
            sdk_quieted_filter(Some("info")),
            "info,iggy=warn,iggy_gateway_kafka=info"
        );
        assert_eq!(
            sdk_quieted_filter(Some("debug")),
            "debug,iggy=warn,iggy_gateway_kafka=debug"
        );
    }

    #[test]
    fn given_the_quieted_filter_should_keep_gateway_logs_and_drop_sdk_info() {
        // `iggy=warn` matches `iggy_gateway_kafka` by prefix, so the built string alone cannot
        // show that the gateway's own lines survive. Only the filter's verdict can.
        let filter = EnvFilter::try_new(sdk_quieted_filter(Some("info"))).expect("valid filter");
        let subscriber = tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_writer(io::sink)
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            assert!(tracing::enabled!(
                target: "iggy_gateway_kafka::server",
                tracing::Level::INFO
            ));
            assert!(!tracing::enabled!(
                target: "iggy::clients::client",
                tracing::Level::INFO
            ));
            assert!(tracing::enabled!(
                target: "iggy::clients::client",
                tracing::Level::WARN
            ));
        });
    }

    #[test]
    fn given_a_gateway_directive_should_not_mistake_it_for_the_sdk() {
        // `iggy_gateway_kafka` shares a prefix with `iggy`, and treating it as an SDK directive
        // would leave the SDK at INFO with the username on every successful login.
        assert_eq!(
            sdk_quieted_filter(Some("iggy_gateway_kafka=debug")),
            "iggy_gateway_kafka=debug,iggy=warn"
        );
    }

    #[test]
    fn given_a_bare_gateway_target_should_not_override_it() {
        // A bare target enables every level for it. Appending `iggy_gateway_kafka=info` would
        // cap what the operator explicitly asked for.
        assert_eq!(
            sdk_quieted_filter(Some("iggy_gateway_kafka")),
            "iggy_gateway_kafka,iggy=warn"
        );
    }

    #[test]
    fn given_an_explicit_sdk_directive_should_be_left_alone() {
        assert_eq!(
            sdk_quieted_filter(Some("info,iggy=trace")),
            "info,iggy=trace"
        );
    }

    use kafka_protocol::messages::sync_group_request::SyncGroupRequestAssignment;
    use kafka_protocol::messages::{GroupId, SyncGroupRequest};
    use kafka_protocol::protocol::{Encodable, StrBytes};
    use serial_test::serial;

    use super::*;
    use crate::protocol::bounds_guard::validate_sync_group_shape;

    async fn tcp_pair() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let client = tokio::spawn(async move { TcpStream::connect(addr).await.unwrap() });
        let (server, _) = listener.accept().await.unwrap();
        let client = client.await.unwrap();
        (client, server)
    }

    /// One plaintext listener on an ephemeral port, the shape every test here runs.
    async fn ephemeral_plaintext() -> (BoundListener, SocketAddr) {
        let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = socket.local_addr().unwrap();
        let listener = BoundListener::new(
            ListenerConfig::new(SecurityProtocol::Plaintext, addr.to_string()),
            socket,
        );
        (listener, addr)
    }

    /// `listener_robustness_tests.rs::e2e_frame_exceeding_max_frame_size_closes_connection`
    /// exercises the oversized-frame-rejection *mechanism* with a small custom `max_frame_size`
    /// (sending an 8 MiB+ frame just to hit the real default would be slow for no extra
    /// coverage) - this pins the default's *value* independently, so a change to the default
    /// cap doesn't slip through untested.
    #[test]
    fn default_max_frame_size_is_eight_mebibytes() {
        assert_eq!(GatewayConfig::default().max_frame_size, 8 * 1024 * 1024);
    }

    #[test]
    fn default_config_is_one_plaintext_listener_without_tls() {
        let config = GatewayConfig::default();
        assert_eq!(
            config.listeners,
            vec![ListenerConfig::new(
                SecurityProtocol::Plaintext,
                "127.0.0.1:9093"
            )]
        );
        assert!(config.tls.is_none());
        assert!(!config.sasl_enabled());
        assert!(!config.tls_enabled());
        assert!(!config.maps_certificate_identities());
    }

    #[test]
    fn given_an_error_of_one_connection_when_accepting_should_retry_at_once() {
        let mut backoff = AcceptBackoff::default();
        for error in [
            io::Error::from(io::ErrorKind::Interrupted),
            io::Error::from(io::ErrorKind::ConnectionAborted),
            io::Error::from(io::ErrorKind::ConnectionReset),
            io::Error::from_raw_os_error(libc::ENETUNREACH),
            io::Error::from_raw_os_error(libc::EHOSTUNREACH),
            io::Error::from_raw_os_error(libc::EPROTO),
            io::Error::from_raw_os_error(libc::EHOSTDOWN),
        ] {
            assert_eq!(backoff.after(&error), None, "{error}");
        }
    }

    #[test]
    fn given_errors_of_the_listener_when_accepting_should_retry_after_a_growing_wait() {
        let mut backoff = AcceptBackoff::default();
        let waits: Vec<_> = [libc::EMFILE, libc::ENFILE, libc::ENOBUFS, libc::ENOMEM]
            .into_iter()
            .map(|code| backoff.after(&io::Error::from_raw_os_error(code)))
            .collect();
        assert_eq!(
            waits,
            [10, 20, 40, 80].map(|millis| Some(Duration::from_millis(millis)))
        );

        let unknown = io::Error::other("an error no list names");
        for _ in 0..10 {
            backoff.after(&unknown);
        }
        assert_eq!(backoff.after(&unknown), Some(ACCEPT_BACKOFF_MAX));

        backoff.reset();
        assert_eq!(backoff.after(&unknown), Some(ACCEPT_BACKOFF_MIN));
    }

    #[tokio::test]
    async fn send_response_writes_header_and_body() {
        let (mut client, mut server) = tcp_pair().await;
        let body = [9u8, 8, 7];

        send_response(
            &mut server,
            0x0102_0304,
            1,
            Bytes::copy_from_slice(&body),
            Duration::from_secs(1),
        )
        .await
        .unwrap();

        let mut len = [0u8; 4];
        client.read_exact(&mut len).await.unwrap();
        assert_eq!(i32::from_be_bytes(len), 8);

        let mut payload = [0u8; 8];
        client.read_exact(&mut payload).await.unwrap();
        assert_eq!(&payload[..4], &[0x01, 0x02, 0x03, 0x04]);
        assert_eq!(payload[4], 0);
        assert_eq!(&payload[5..], &body);
    }

    #[tokio::test]
    async fn read_frame_rejects_negative_length() {
        let (mut client, mut server) = tcp_pair().await;
        client.write_all(&(-1_i32).to_be_bytes()).await.unwrap();
        let err = read_frame(
            &mut server,
            64,
            Duration::from_secs(5),
            Duration::from_secs(1),
        )
        .await
        .unwrap_err();
        assert!(matches!(
            err,
            KafkaProtocolError::Wire(KafkaWireError::InvalidFrameLength(-1))
        ));
    }

    #[tokio::test]
    async fn read_frame_returns_eof_after_prefix_when_body_missing() {
        let (mut client, mut server) = tcp_pair().await;
        client.write_all(&(5_i32).to_be_bytes()).await.unwrap();
        client.shutdown().await.unwrap();
        let err = read_frame(
            &mut server,
            64,
            Duration::from_secs(5),
            Duration::from_secs(1),
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("connection closed"));
    }

    #[tokio::test]
    async fn read_frame_times_out_after_partial_body() {
        let (mut client, mut server) = tcp_pair().await;
        client.write_all(&(5_i32).to_be_bytes()).await.unwrap();
        client.write_all(&[1, 2]).await.unwrap();
        let err = read_frame(
            &mut server,
            64,
            Duration::from_secs(5),
            Duration::from_millis(50),
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("read timeout"));
    }

    #[tokio::test]
    async fn read_frame_times_out_when_client_sends_nothing() {
        let (_client, mut server) = tcp_pair().await;
        let err = read_frame(
            &mut server,
            64,
            Duration::from_millis(50),
            Duration::from_secs(1),
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("idle timeout"));
    }

    #[tokio::test]
    async fn server_shutdown_does_not_stall_past_drain_timeout() {
        let (listener, addr) = ephemeral_plaintext().await;
        let (tx, rx) = broadcast::channel(1);
        let server = KafkaGateway::new(GatewayConfig {
            // Idle timeout is intentionally long - cancellation + drain deadline, not the
            // idle timeout, must bound shutdown here.
            idle_timeout: Duration::from_mins(10),
            shutdown_drain_timeout: Duration::from_millis(200),
            ..GatewayConfig::default()
        });
        let handle = tokio::spawn(async move { server.run(vec![listener], rx).await });

        // Held open, never sends a frame: without cancellation the task would park in
        // read_frame's idle wait for the full 600s idle_timeout.
        let mut held = TcpStream::connect(addr).await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;

        tx.send(()).unwrap();
        let result = tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .expect("shutdown must return well within the 600s idle_timeout")
            .unwrap();
        assert!(result.is_ok());

        // Cancellation must close the held socket so the client sees EOF, not a silent stall.
        let mut buf = [0u8; 1];
        let n = tokio::time::timeout(Duration::from_secs(1), held.read(&mut buf))
            .await
            .expect("held connection must be closed on shutdown")
            .unwrap();
        assert_eq!(n, 0, "shutdown must deliver EOF to idle clients");
    }

    #[tokio::test]
    async fn server_rejects_connections_beyond_max_connections() {
        let (listener, addr) = ephemeral_plaintext().await;
        let (tx, rx) = broadcast::channel(1);
        let server = KafkaGateway::new(GatewayConfig {
            max_connections: 1,
            ..GatewayConfig::default()
        });
        let handle = tokio::spawn(async move { server.run(vec![listener], rx).await });

        // First connection holds the only permit by never sending a frame.
        let held = TcpStream::connect(addr).await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;

        // Second connection should be accepted at the TCP level (backlog) but closed
        // immediately by the server once the permit acquisition fails.
        let mut rejected = TcpStream::connect(addr).await.unwrap();
        let mut buf = [0u8; 1];
        let n = tokio::time::timeout(Duration::from_secs(1), rejected.read(&mut buf))
            .await
            .expect("server should close rejected connection promptly")
            .unwrap();
        assert_eq!(n, 0, "rejected connection should be closed with EOF");

        tx.send(()).unwrap();
        drop(held);
        handle.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn server_run_exits_when_shutdown_channel_closed() {
        let (listener, _addr) = ephemeral_plaintext().await;
        let (tx, rx) = broadcast::channel(1);
        drop(tx);
        let server = KafkaGateway::new(GatewayConfig::default());
        assert!(server.run(vec![listener], rx).await.is_ok());
    }

    #[tokio::test]
    async fn server_run_exits_when_shutdown_receiver_is_lagged() {
        let (listener, _addr) = ephemeral_plaintext().await;
        let (tx, rx) = broadcast::channel(1);
        tx.send(()).unwrap();
        tx.send(()).unwrap();
        let server = KafkaGateway::new(GatewayConfig::default());
        assert!(server.run(vec![listener], rx).await.is_ok());
    }

    #[tokio::test]
    async fn server_run_exits_on_shutdown_signal_ok() {
        let (listener, addr) = ephemeral_plaintext().await;
        let (tx, rx) = broadcast::channel(1);
        let server = KafkaGateway::new(GatewayConfig::default());
        let handle = tokio::spawn(async move { server.run(vec![listener], rx).await });

        let stream = TcpStream::connect(addr).await.unwrap();
        tx.send(()).unwrap();
        drop(stream);
        assert!(handle.await.unwrap().is_ok());
    }

    #[tokio::test]
    async fn server_run_refuses_an_empty_listener_list() {
        let (_tx, rx) = broadcast::channel(1);
        let server = KafkaGateway::new(GatewayConfig::default());
        assert!(server.run(Vec::new(), rx).await.is_err());
    }

    #[tokio::test]
    async fn server_run_refuses_a_tls_listener_without_material() {
        let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let listener = BoundListener::new(
            ListenerConfig::new(SecurityProtocol::Ssl, "127.0.0.1:0"),
            socket,
        );
        let (_tx, rx) = broadcast::channel(1);
        let error = KafkaGateway::new(GatewayConfig::default())
            .run(vec![listener], rx)
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("IGGY_KAFKA_TLS_CERT_FILE"), "got: {error}");
    }

    #[tokio::test]
    async fn server_run_refuses_tls_material_without_a_tls_listener() {
        let (listener, _addr) = ephemeral_plaintext().await;
        let (_tx, rx) = broadcast::channel(1);
        let config = GatewayConfig {
            tls: Some(TlsConfig::new("unused.pem", "unused.pem")),
            ..GatewayConfig::default()
        };
        let error = KafkaGateway::new(config)
            .run(vec![listener], rx)
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("no listener uses it"), "got: {error}");
    }

    #[tokio::test]
    async fn read_frame_accepts_exact_max_frame_size() {
        let (mut client, mut server) = tcp_pair().await;
        let max_frame_size = 64usize;
        let payload = vec![0xABu8; max_frame_size];
        client
            .write_all(&i32::try_from(max_frame_size).unwrap().to_be_bytes())
            .await
            .unwrap();
        client.write_all(&payload).await.unwrap();
        let frame = read_frame(
            &mut server,
            max_frame_size,
            Duration::from_secs(5),
            Duration::from_secs(1),
        )
        .await
        .unwrap();
        assert_eq!(frame.len(), max_frame_size);
    }

    #[tokio::test]
    async fn read_frame_reassembles_frame_spanning_multiple_read_chunks() {
        // frame_len exceeds READ_CHUNK, forcing the incremental reserve()+read_buf loop
        // through more than one iteration - guards the switch away from a single
        // BytesMut::with_capacity(frame_len) upfront allocation.
        let (mut client, mut server) = tcp_pair().await;
        let frame_len = READ_CHUNK + 1024;
        let payload: Vec<u8> = (0..frame_len)
            .map(|i| u8::try_from(i % 251).expect("i % 251 < 256"))
            .collect();
        client
            .write_all(&i32::try_from(frame_len).unwrap().to_be_bytes())
            .await
            .unwrap();
        client.write_all(&payload).await.unwrap();
        let frame = read_frame(
            &mut server,
            frame_len,
            Duration::from_secs(5),
            Duration::from_secs(1),
        )
        .await
        .unwrap();
        assert_eq!(&frame[..], &payload[..]);
    }

    #[tokio::test]
    async fn read_frame_rejects_frame_larger_than_max() {
        let (mut client, mut server) = tcp_pair().await;
        let max_frame_size = 64usize;
        client.write_all(&65_i32.to_be_bytes()).await.unwrap();
        let err = read_frame(
            &mut server,
            max_frame_size,
            Duration::from_secs(5),
            Duration::from_secs(1),
        )
        .await
        .unwrap_err();
        assert!(matches!(
            err,
            KafkaProtocolError::Wire(KafkaWireError::FrameTooLarge {
                max_bytes: 64,
                actual_bytes: 65,
            })
        ));
    }

    #[tokio::test]
    async fn send_response_v0_writes_correlation_id_only() {
        let (mut client, mut server) = tcp_pair().await;
        let body = [5u8, 6, 7];

        send_response(
            &mut server,
            0x0000_00AB,
            0,
            Bytes::copy_from_slice(&body),
            Duration::from_secs(1),
        )
        .await
        .unwrap();

        let mut len = [0u8; 4];
        client.read_exact(&mut len).await.unwrap();
        assert_eq!(i32::from_be_bytes(len), 7);

        let mut payload = [0u8; 7];
        client.read_exact(&mut payload).await.unwrap();
        assert_eq!(&payload[..4], &[0, 0, 0, 0xAB]);
        assert_eq!(&payload[4..], &body);
    }

    /// `#[serial]`, unkeyed (shares `bridge::config`'s default group - both this module and
    /// `bridge::config` compile into the same lib unit-test binary. `main.rs`'s own `#[serial]`
    /// tests do NOT share this group: `main.rs` is the separate `iggy-gateway-kafka` bin's own
    /// test harness, a different process, and `serial_test`'s mutex is process-local - see the
    /// first of those tests' doc comment for the mirror-image note): `init_tracing` reads `RUST_LOG` with
    /// `std::env::var`, and edition 2024's `env::set_var`/`remove_var` are unsound against *any*
    /// concurrent env read in another thread, not just a write to the same key - a set/remove
    /// elsewhere in this binary racing this read is exactly the hazard, regardless of which var
    /// either side touches.
    #[test]
    #[serial]
    fn init_tracing_is_idempotent() {
        let _first_guard = init_tracing();
        let _second_guard = init_tracing();
    }

    #[test]
    fn given_a_cap_of_zero_should_refuse_the_config_and_name_the_variable() {
        type ZeroCap = fn(&mut GatewayConfig);
        let zeroed: [(&str, ZeroCap); 6] = [
            ("IGGY_KAFKA_MAX_GROUPS", |config| {
                config.group.max_groups = 0;
            }),
            ("IGGY_KAFKA_MAX_MEMBERS_PER_GROUP", |config| {
                config.group.max_members_per_group = 0;
            }),
            ("IGGY_KAFKA_MAX_TOTAL_MEMBERS", |config| {
                config.group.max_total_members = 0;
            }),
            ("IGGY_KAFKA_MAX_MEMBER_BLOB_BYTES", |config| {
                config.group.max_member_blob_bytes = 0;
            }),
            ("IGGY_KAFKA_MAX_GROUP_ROSTER_BYTES", |config| {
                config.group.max_group_roster_bytes = 0;
            }),
            ("IGGY_KAFKA_MAX_TOPICS_PER_ADMIN_REQUEST", |config| {
                config.max_topics_per_admin_request = 0;
            }),
        ];
        GatewayConfig::default()
            .check_limits()
            .expect("the defaults are in range");
        for (variable, zero) in zeroed {
            let mut config = GatewayConfig::default();
            zero(&mut config);
            let error = config.check_limits().expect_err("0 is refused").to_string();
            assert!(error.contains(variable), "{error}");
        }
    }

    /// The largest member cap is the most assignments that the `SyncGroup` of a group leader
    /// carries past the bounds guard, one for each member.
    #[test]
    fn given_the_largest_member_cap_should_pass_the_sync_group_of_a_full_group() {
        let sync_group = |members: usize| {
            let assignments = (0..members)
                .map(|member| {
                    SyncGroupRequestAssignment::default()
                        .with_member_id(StrBytes::from(format!("member-{member}")))
                        .with_assignment(Bytes::from_static(b"assignment"))
                })
                .collect();
            let request = SyncGroupRequest::default()
                .with_group_id(GroupId(StrBytes::from_static_str("group")))
                .with_generation_id(1)
                .with_member_id(StrBytes::from_static_str("member-0"))
                .with_assignments(assignments);
            let mut body = BytesMut::new();
            request.encode(&mut body, 5).expect("the request encodes");
            body.freeze()
        };
        let with_members = |max_members_per_group| GatewayConfig {
            group: GroupCoordinatorConfig {
                max_members_per_group,
                ..GroupCoordinatorConfig::default()
            },
            ..GatewayConfig::default()
        };
        let largest = with_members(MAX_REQUEST_ELEMENTS);
        largest.check_limits().expect("the largest cap is accepted");
        validate_sync_group_shape(5, &sync_group(MAX_REQUEST_ELEMENTS), largest.max_frame_size)
            .expect("the guard passes one assignment for each member of a full group");

        let error = with_members(MAX_REQUEST_ELEMENTS + 1)
            .check_limits()
            .expect_err("one more member is refused")
            .to_string();
        assert!(
            error.contains("IGGY_KAFKA_MAX_MEMBERS_PER_GROUP"),
            "{error}"
        );
        assert!(
            validate_sync_group_shape(
                5,
                &sync_group(MAX_REQUEST_ELEMENTS + 1),
                largest.max_frame_size
            )
            .is_err(),
            "the guard refuses one more assignment"
        );
    }

    #[tokio::test]
    async fn given_a_topic_cap_of_zero_the_gateway_should_refuse_to_start() {
        let config = GatewayConfig {
            max_topics_per_admin_request: 0,
            ..GatewayConfig::default()
        };
        let (listener, _) = ephemeral_plaintext().await;
        let (_shutdown, receiver) = broadcast::channel(1);
        let run = KafkaGateway::new(config).run(vec![listener], receiver);
        let error = timeout(Duration::from_secs(10), run)
            .await
            .expect("the gateway refuses at startup instead of serving")
            .expect_err("the gateway refuses a cap that refuses every admin request")
            .to_string();
        assert!(
            error.contains("IGGY_KAFKA_MAX_TOPICS_PER_ADMIN_REQUEST"),
            "{error}"
        );
    }
}
