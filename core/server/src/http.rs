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

//! Shard-0 HTTP/REST listener. This root binds the listener and assembles the
//! router; the rest is split across submodules: the `state` bridge and axum
//! `State`, the bearer `extractor`, the `jwt` issuer and its `jwks` resolver,
//! the `oidc` single sign-on of the web UI, the route `handlers`, the
//! `node_metrics` route, the `reads` gates, the `submit` write paths, `wire`
//! request mapping, partition-write `admission`, committed-reply `reply`
//! decoding, the rejection `error` types, and per-credential `session` state.

mod admission;
mod error;
mod external_auth;
mod extractor;
mod forward;
mod handlers;
mod jwks;
mod jwt;
mod metrics;
mod node_metrics;
mod oidc;
mod peer;
mod reads;
mod relay_proof;
mod reply;
mod session;
mod state;
mod submit;
mod tls;
#[cfg(feature = "iggy-web")]
mod web;
mod wire;

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::fmt::Display;
use std::io;
use std::net::SocketAddr;
use std::rc::Rc;
use std::str::FromStr;
use std::sync::Arc;

use axum::extract::connect_info::Connected;
use axum::extract::{DefaultBodyLimit, Request};
use axum::http::{HeaderName, HeaderValue, Method, StatusCode, Version, header::CONNECTION};
use axum::middleware::{Next, from_fn, from_fn_with_state};
use axum::response::Response;
use axum::routing::{delete, get, post, put};
use axum::{Extension, Router};
use compio::net::{TcpListener, TcpStream};
use configs::cluster::{ClusterConfig, http_forwarding_key_material};
use configs::http::{HttpConfig, HttpCorsConfig};
use configs::server::ServerConfig;
use iggy_common::{
    ActivateRelease, BeginImport, BeginMigration, DecideMigration, EvacuateClusterNode, IggyError,
    MaintainClusterNode, MoveClusterPartition, OpenImport, PrepareImport, PromoteMetadataVoters,
    RedistributeClusterNodes, RemoveMetadataVoter, ReplaceClusterNode, SealMigration,
};
use message_bus::{ConnectionCap, ConnectionPermit, client_listener};
use send_wrapper::SendWrapper;
use tower_http::cors::{AllowOrigin, CorsLayer};
use tracing::{error, info, warn};

use crate::cluster_meta::ClusterRoster;
use crate::http::handlers::{
    admit_cluster_node, attest_cluster_migration, cancel_cluster_operation, change_password,
    create_cg, create_partitions, create_pat, create_stream, create_topic, create_user, delete_cg,
    delete_consumer_offset, delete_partitions, delete_pat, delete_pat_named_login, delete_segments,
    delete_stream, delete_topic, delete_user, describe_options, get_active_cluster_operation,
    get_cg, get_cgs, get_client, get_clients, get_cluster_identity, get_cluster_members,
    get_cluster_metadata, get_cluster_operation, get_cluster_operation_of_request,
    get_consumer_offset, get_metadata_changes, get_partitions, get_pats, get_snapshot, get_stats,
    get_stream, get_streams, get_topic, get_topics, get_user, get_users, login_user,
    login_with_personal_access_token, logout_user, manage_cluster_with, ping, poll_messages,
    poll_messages_committing, poll_messages_deferred, ready, refresh_token, retire_geo_origin,
    send_messages, store_consumer_offset, update_permissions, update_stream, update_topic,
    update_user,
};
use crate::http::jwt::JwtManager;
use crate::http::oidc::login::OidcLogin;
use crate::http::session::RegistrationBarrier;
use crate::http::state::{ForwardState, HttpInner, HttpState, insert_view_header};
use crate::server_error::ServerError;
use crate::shell::ServerShard;

/// The shard-0 HTTP listener before its socket exists: the address to bind
/// and the config products the serve loop needs. Built first at boot, so a
/// bad `[http.*]` section fails before any listener accepts; [`Self::bind`]
/// opens the socket.
pub struct PreparedHttp {
    addr: SocketAddr,
    jwt: JwtManager,
    oidc: Option<Arc<OidcLogin>>,
    forward: ForwardState,
    cors: Option<CorsLayer>,
    metrics_endpoint: Option<String>,
    max_request_size: usize,
}

/// The shard-0 HTTP listener between bind and serve, held apart so the bound
/// port can be published (cluster roster, `current_config.toml`) before any
/// request is answered.
pub struct BoundHttp {
    listener: TcpListener,
    pub bound_addr: SocketAddr,
    prepared: PreparedHttp,
}

/// Validate the HTTP config and build what the serve loop needs, without
/// opening the socket; [`PreparedHttp::bind`] binds it and [`start`] serves
/// it. The caller gates this to shard 0 and to `http.enabled`.
///
/// # Errors
///
/// Returns [`ServerError`] if the JWT manager cannot be built from
/// `http_config.jwt`, `[http.oidc]` cannot be served by this build or host,
/// the `[http.cors]` config is invalid, the `[http.tls]` forwarding
/// credentials cannot be loaded, or the `[http.metrics]` endpoint is not a
/// free route path.
pub fn prepare(
    addr: SocketAddr,
    http_config: &HttpConfig,
    cluster: &ClusterConfig,
) -> Result<PreparedHttp, ServerError> {
    // In cluster mode with no configured JWT secret the signing key derives
    // from the cluster PSK, so a bearer minted on any node verifies on every
    // node - the invariant follower-to-primary forwarding depends on.
    let cluster_psk =
        (cluster.enabled && cluster.auth.enabled && !cluster.auth.shared_secret.is_empty())
            .then_some(cluster.auth.shared_secret.as_str());
    let jwt = JwtManager::build(&http_config.jwt, cluster_psk)?;
    let oidc = OidcLogin::build(http_config)?.map(Arc::new);
    // Forwarding needs a bearer every node can verify; without key material it
    // degrades to off (metadata followers and partition backups answer the
    // transient 503) instead of failing the boot, so keyless clusters still
    // serve HTTP node-locally.
    let key_material = http_forwarding_key_material(&http_config.jwt, cluster);
    if cluster.enabled && key_material.is_none() {
        warn!(
            "cluster mode with http enabled but no http.jwt secrets and no cluster.auth: bearers are node-local and forwarding is disabled - control-plane writes on followers, and message sends, polls and consumer offset calls on a node that is not the partition primary, answer a transient 503 (code 58); partition primaries are spread over the nodes, which makes that the common case; configure http.jwt encoding/decoding secrets or enable cluster.auth (identical on every node) to activate forwarding"
        );
    }
    // Saturating: a configured limit past the pointer width (32-bit target,
    // >4 GiB value) clamps to the largest enforceable cap instead of wrapping.
    let max_request_size =
        usize::try_from(http_config.max_request_size.as_bytes_u64()).unwrap_or(usize::MAX);
    let forward = forward::build_forward_state(&http_config.tls, max_request_size, key_material)?;
    // Validated here, before the socket opens, so a bad [http.cors] fails boot
    // before the "started" log prints.
    let cors = http_config
        .cors
        .enabled
        .then(|| configure_cors(&http_config.cors))
        .transpose()?;
    // Same early-fail rule for the scrape path: axum panics on a route
    // without a leading '/' and on a second handler for the same route, so
    // reject both as a config error instead.
    let metrics_endpoint = metrics::validated_endpoint(&http_config.metrics, oidc.is_some())?;
    Ok(PreparedHttp {
        addr,
        jwt,
        oidc,
        forward,
        cors,
        metrics_endpoint,
        max_request_size,
    })
}

impl PreparedHttp {
    /// Open the socket. Kept apart from [`prepare`] so the caller can order it
    /// after any boot step that may block, and the port never sits listening
    /// with nothing serving it.
    ///
    /// # Errors
    ///
    /// Returns [`ServerError`] if the listener cannot bind to the prepared
    /// address.
    pub fn bind(self) -> Result<BoundHttp, ServerError> {
        let (listener, bound_addr) = client_listener::tcp::bind(self.addr).map_err(|source| {
            error!(addr = %self.addr, error = %source, "failed to bind HTTP listener");
            source
        })?;
        Ok(BoundHttp {
            listener,
            bound_addr,
            prepared: self,
        })
    }
}

/// The settings that the HTTP server reads beside its listener: the `[http]`
/// section, the size of the replicated client table, and the whole config.
pub struct HttpSettings<'a> {
    /// The `[http]` section of the config.
    pub http_config: &'a HttpConfig,
    /// The `[metadata] clients_table_max` setting.
    pub clients_table_max: usize,
    /// The whole server config, shared with the request handlers.
    pub server_config: Arc<ServerConfig>,
}

/// Assemble the router over a bound listener and spawn the `cyper-axum`
/// serve loop as a background task on shard 0's compio runtime. Serves HTTPS
/// when `http.tls.enabled` (a TLS accept pump feeds handshaken streams to the
/// serve loop, see [`mod@tls`]), plain HTTP otherwise; the listener stops
/// when the bus shutdown token fires.
///
/// Both paths count every accepted socket in `connections`, the node's cap on
/// client sockets, and close a socket past it at accept.
///
/// `roster` is shard 0's own [`ClusterRoster`], so the HTTP and binary
/// cluster-metadata reads serve one truth.
///
/// # Errors
///
/// Returns [`ServerError`] if the `[http.tls]` server credentials cannot be
/// loaded.
pub fn start(
    bound: BoundHttp,
    shard: &Rc<ServerShard>,
    session_liveness: Rc<RefCell<crate::consumer_group::lease::ConsumerGroupLiveness>>,
    HttpSettings {
        http_config,
        clients_table_max,
        server_config: shared_config,
    }: HttpSettings<'_>,
    roster: Rc<ClusterRoster>,
    connections: &Rc<ConnectionCap>,
    shard_metrics_all: &[shard::metrics::ShardMetrics],
) -> Result<(), ServerError> {
    let BoundHttp {
        listener,
        bound_addr,
        prepared:
            PreparedHttp {
                jwt,
                oidc,
                forward,
                cors,
                metrics_endpoint,
                max_request_size,
                ..
            },
    } = bound;
    let state: HttpState = SendWrapper::new(Rc::new(HttpInner {
        session_liveness,
        shard: Rc::clone(shard),
        jwt,
        oidc,
        server_config: shared_config,
        sessions: RefCell::new(HashMap::new()),
        registrations: RegistrationBarrier::default(),
        roster,
        max_http_sessions: crate::http::session::max_http_sessions(clients_table_max),
        in_flight_writes: Cell::new(0),
        forward,
        metrics: metrics::HttpMetrics::init(shard_metrics_all),
        metadata_watermarks: Rc::default(),
    }));
    let app = router(
        state,
        max_request_size,
        cors,
        metrics_endpoint.as_deref(),
        http_config.web_ui,
    );

    if http_config.tls.enabled {
        let server_config = tls::load_http_tls_server_config(&http_config.tls)?;
        let (handshaken, pump) = tls::spawn_accept_pump(
            listener,
            server_config,
            Rc::clone(connections),
            shard.bus.config().handshake_grace,
            shard.bus.token(),
        );
        shard.bus.track_background(pump);
        info!(address = %bound_addr, "server HTTPS listener started");
        let handle = compio::runtime::spawn(tls::serve(handshaken, app, shard.bus.token()));
        shard.bus.track_background(handle);
    } else {
        info!(address = %bound_addr, "server HTTP listener started");
        let shutdown = shard.bus.token();
        let listener = CappedListener {
            listener,
            connections: Rc::clone(connections),
        };
        let handle = compio::runtime::spawn(async move {
            if let Err(error) = cyper_axum::serve(
                listener,
                app.into_make_service_with_connect_info::<ClientAddr>(),
            )
            .with_graceful_shutdown(async move { shutdown.wait().await })
            .await
            {
                error!(%error, "server HTTP listener terminated with error");
            }
        });
        shard.bus.track_background(handle);
    }

    Ok(())
}

/// Connect-info payload carrying the peer socket address of an HTTP client.
///
/// The plain listener records it through axum's connect-info make-service
/// (the [`Connected`] impl below); the TLS path cannot (its hand-rolled serve
/// loop bypasses the make-service), so `tls::serve` injects the identical
/// `ConnectInfo<ClientAddr>` extension per connection instead. Handlers read
/// it through the `Identity` extractor's `client_ip`, which picks the
/// advertised address a client is told about - never authorization.
///
/// It also holds the connection's slot in the node's connection cap. The
/// per-connection service owns this value, so the slot frees when hyper drops
/// the connection.
#[derive(Debug, Clone)]
pub struct ClientAddr {
    pub addr: SocketAddr,
    _permit: Option<Arc<ConnectionPermit>>,
}

impl Connected<cyper_axum::IncomingStream<'_, CappedListener>> for ClientAddr {
    fn connect_info(stream: cyper_axum::IncomingStream<'_, CappedListener>) -> Self {
        stream.remote_addr().clone()
    }
}

/// The plain HTTP listener behind the node's connection cap. A socket past
/// the cap is closed at accept.
pub struct CappedListener {
    listener: TcpListener,
    connections: Rc<ConnectionCap>,
}

impl cyper_axum::Listener for CappedListener {
    type Io = TcpStream;
    /// The permit is `None` only for the listener's own local address.
    type Addr = ClientAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            // The `TcpListener` impl retries accept errors, and waits a second
            // after one that is not about the connection, such as `EMFILE`.
            let (stream, addr) = cyper_axum::Listener::accept(&mut self.listener).await;
            if let Some(permit) = self.connections.try_acquire() {
                let permit = Some(Arc::new(permit));
                return (
                    stream,
                    ClientAddr {
                        addr,
                        _permit: permit,
                    },
                );
            }
        }
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        let addr = self.listener.local_addr()?;
        Ok(ClientAddr {
            addr,
            _permit: None,
        })
    }
}

const PING_PATH: &str = "/ping";
const READY_PATH: &str = "/ready";
const OIDC_LOGIN_PATH: &str = "/auth/login";
const OIDC_CALLBACK_PATH: &str = "/auth/callback";
const OIDC_SESSION_PATH: &str = "/auth/session";
/// The page of the web UI that collects the token of a single sign-on.
const UI_SSO_PATH: &str = "/ui/auth/sso";
const UI_SIGN_IN_PATH: &str = "/ui/auth/sign-in";

/// The metrics of one node of the cluster, relayed when another node gets the
/// request ([`forward::relay_node_metrics`]).
const NODE_METRICS_PATH: &str = "/cluster/nodes/{replica_id}/metrics";

/// Assemble the shard-0 router: unauthenticated health + login routes plus the
/// authenticated REST surface.
///
/// The surface is split by consensus dependency. The control-plane routes -
/// whose writes all commit through the metadata consensus group - carry the
/// `forward_to_primary` route layer, so on a follower they are relayed to the
/// primary instead of failing with a transient 503 (reads under that layer
/// still serve locally unless `?consistency=linearizable`). The partition
/// routes go to the primary of their partition instead. The local routes
/// are not relayed: health, the login/refresh flows (STM read + JWT mint; a
/// login that needs the external auth callout answers 503 off the primary),
/// node-local reads, and the metadata floor another node reads here,
/// whose caller proves itself with a relay proof instead of a bearer.
///
/// `max_request_size` becomes the router-wide `DefaultBodyLimit` (413 past
/// it), exactly like the legacy server: it bounds the per-request term of the
/// admission math - what one body may cost in bytes and decode CPU - while
/// the in-flight caps bound the multiplier. Those 413s reject the body unread,
/// so they are stamped `Connection: close` (see below).
///
/// `cors`, present only when `[http.cors]` is enabled, is applied as the
/// outermost layer. This node authenticates per route (the `Authenticated` /
/// `Identity` extractors), so a preflight `OPTIONS` - which carries no
/// `Authorization` header and matches none of the method routes - would 401 or
/// 405 if it reached the router; the outermost `CorsLayer` answers it first
/// instead, and stamps the CORS response headers over every reply, including
/// the inner layer's `iggy-view`.
///
/// `metrics_endpoint`, present only when `[http.metrics]` is enabled, mounts
/// the auth-only scrape route among the local routes (a scrape must describe
/// the serving node, never a forwarded primary), mounts the route that names
/// the node to scrape, and switches on the request-counting layer.
///
/// The single sign-on routes, mounted only when `[http.oidc]` is enabled, are
/// local too: every step works on any node.
fn router(
    state: HttpState,
    max_request_size: usize,
    cors: Option<CorsLayer>,
    metrics_endpoint: Option<&str>,
    web_ui: bool,
) -> Router {
    // Cloned for the response layer so `Iggy-View` reads the live view per
    // response; the original `state` is moved into `with_state` below.
    let view_source = state.clone();
    // Counter handle taken before `state` moves below; the counting layer
    // shares it with the registry the scrape handler encodes.
    let http_requests = metrics_endpoint
        .is_some()
        .then(|| state.metrics.request_counter());
    let oidc = state.oidc.clone();
    let has_oidc_redirects = oidc.is_some();
    let router = Router::new()
        .merge(forwardable_routes(state.clone()))
        .merge(partition_routes(state.clone()))
        .merge(local_routes())
        .merge(metrics_routes(metrics_endpoint))
        .merge(oidc_routes(oidc.clone()))
        .with_state(state)
        .layer(DefaultBodyLimit::max(max_request_size))
        .layer(from_fn(move |request: Request, next: Next| {
            let view_source = view_source.clone();
            // Public probes must not expose the metadata view or applied op,
            // and neither must the public redirects of a single sign-on. Without
            // one, their paths are free for the metrics endpoint.
            let suppress_view = match request.uri().path() {
                PING_PATH | READY_PATH => true,
                OIDC_LOGIN_PATH | OIDC_CALLBACK_PATH => has_oidc_redirects,
                _ => false,
            };
            async move {
                let response = next.run(request).await;
                if suppress_view {
                    response
                } else {
                    insert_view_header(&view_source, response)
                }
            }
        }))
        .layer(from_fn(close_on_payload_too_large));
    let router = match cors {
        Some(cors) => router.layer(cors),
        None => router,
    };
    // Outermost, mirroring the legacy server's wiring: every request is
    // counted, including CORS preflights answered by the layer beneath.
    let router = match http_requests {
        Some(http_requests) => router.layer(from_fn(move |request: Request, next: Next| {
            let _: u64 = http_requests.inc();
            async move { next.run(request).await }
        })),
        None => router,
    };

    // `with_state(())` finalizes every route eagerly, once for the whole
    // listener - including the web-ui routes merged after the stateful
    // `with_state` above, which would otherwise stay boxed handlers that
    // axum rebuilds per request. Identity on already-finalized routes, so
    // both the plain and the TLS serve paths share the finalized form.
    merge_web_ui(router, web_ui, metrics_endpoint, oidc.as_deref()).with_state(())
}

/// The single sign-on of the web UI, or no route when it is off. The browser
/// navigates to the first two routes, and the UI calls the third.
#[expect(
    clippy::option_if_let_else,
    reason = "tests/openapi_routes.rs reads a merged router only as a `match` or a chain on `Router::new()`"
)]
fn oidc_routes(oidc: Option<Arc<OidcLogin>>) -> Router<HttpState> {
    match oidc {
        Some(oidc) => Router::new()
            .route(OIDC_LOGIN_PATH, get(oidc::start_login))
            .route(OIDC_CALLBACK_PATH, get(oidc::finish_login))
            .route(OIDC_SESSION_PATH, post(oidc::take_session))
            .layer(Extension(oidc)),
        None => Router::new(),
    }
}

/// The routes that never need a primary: health, the login and refresh flows,
/// node-local reads and the metadata floor.
fn local_routes() -> Router<HttpState> {
    Router::new()
        .route(PING_PATH, get(ping))
        .route(READY_PATH, get(ready))
        .route("/users/login", post(login_user))
        .route("/users/refresh-token", post(refresh_token))
        .route(
            "/personal-access-tokens/login",
            post(login_with_personal_access_token),
        )
        .route("/stats", get(get_stats))
        .route("/options/{scope}", get(describe_options))
        .route("/snapshot", post(get_snapshot))
        .route("/metadata/changes", get(get_metadata_changes))
        .route("/cluster/metadata", get(get_cluster_metadata))
        .route("/cluster/identity", get(get_cluster_identity))
        .route("/cluster/migrations/attest", post(attest_cluster_migration))
        .route(
            forward::METADATA_FLOOR_PATH,
            get(forward::answer_metadata_floor),
        )
        .route("/clients", get(get_clients))
        .route("/clients/{client_id}", get(get_client))
}

/// The scrape route at `metrics_endpoint` and the route that names the node to
/// scrape, or no route when metrics are off. The first is a local route: a
/// scrape describes the serving node.
#[expect(
    clippy::option_if_let_else,
    reason = "tests/openapi_routes.rs reads a merged router only as a `match` or a chain on `Router::new()`"
)]
fn metrics_routes(metrics_endpoint: Option<&str>) -> Router<HttpState> {
    match metrics_endpoint {
        Some(endpoint) => Router::new()
            .route(endpoint, get(handlers::get_metrics))
            .route(NODE_METRICS_PATH, get(node_metrics::get_node_metrics)),
        None => Router::new(),
    }
}

/// Every request of a partition runs on the primary of its partition group,
/// reads included, as on the binary transports: the node that receives one
/// chooses the partition, serves it, and relays the request once when its
/// owner refuses as a backup ([`forward::serve_partition`]).
fn partition_routes(state: HttpState) -> Router<HttpState> {
    Router::new()
        .route(
            "/streams/{stream_id}/topics/{topic_id}/messages",
            post(send_messages).get(poll_messages),
        )
        .route(
            "/streams/{stream_id}/topics/{topic_id}/messages/deferred",
            get(poll_messages_deferred).post(poll_messages_committing),
        )
        .route(
            "/streams/{stream_id}/topics/{topic_id}/consumer-offsets",
            put(store_consumer_offset).get(get_consumer_offset),
        )
        .route(
            "/streams/{stream_id}/topics/{topic_id}/consumer-offsets/{consumer_id}",
            delete(delete_consumer_offset),
        )
        .route_layer(from_fn_with_state(
            state,
            forward::forward_partition_request,
        ))
}

/// The control-plane route table: every write here commits through the
/// metadata consensus group, so the shared `forward_to_primary` route layer
/// (holding `state`) relays them on a follower.
fn forwardable_routes(state: HttpState) -> Router<HttpState> {
    Router::new()
        .route("/users", get(get_users).post(create_user))
        .route(
            "/users/{user_id}",
            get(get_user).put(update_user).delete(delete_user),
        )
        .route("/users/{user_id}/password", put(change_password))
        .route("/users/{user_id}/permissions", put(update_permissions))
        // Static `logout` outranks the `{user_id}` capture in axum's matcher, so
        // `DELETE /users/logout` never misroutes to `delete_user`.
        .route("/users/logout", delete(logout_user))
        .route("/streams", get(get_streams).post(create_stream))
        .route(
            "/streams/{stream_id}",
            get(get_stream).put(update_stream).delete(delete_stream),
        )
        .route(
            "/streams/{stream_id}/topics",
            get(get_topics).post(create_topic),
        )
        .route(
            "/streams/{stream_id}/topics/{topic_id}",
            get(get_topic).put(update_topic).delete(delete_topic),
        )
        .route(
            "/streams/{stream_id}/topics/{topic_id}/partitions",
            get(get_partitions)
                .post(create_partitions)
                .delete(delete_partitions),
        )
        .route(
            "/streams/{stream_id}/topics/{topic_id}/partitions/{partition_id}",
            delete(delete_segments),
        )
        .route(
            "/streams/{stream_id}/topics/{topic_id}/consumer-groups",
            get(get_cgs).post(create_cg),
        )
        .route(
            "/streams/{stream_id}/topics/{topic_id}/consumer-groups/{group_id}",
            get(get_cg).delete(delete_cg),
        )
        .route("/personal-access-tokens", get(get_pats).post(create_pat))
        .route("/personal-access-tokens/{name}", delete(delete_pat))
        // Static routes outrank `{name}`, so DELETE on a token named `login` would hit the POST-only
        // login route (405). Registered here rather than in `local` to keep forwarding to the primary.
        .route(
            "/personal-access-tokens/login",
            delete(delete_pat_named_login),
        )
        .route("/geo/origins/{origin}/retire", post(retire_geo_origin))
        .route(
            "/cluster/members",
            get(get_cluster_members).post(admit_cluster_node),
        )
        .route(
            "/cluster/operations/active",
            get(get_active_cluster_operation),
        )
        .route(
            "/cluster/operations/requests/{request_id}",
            get(get_cluster_operation_of_request),
        )
        .route(
            "/cluster/operations/{operation_id}",
            get(get_cluster_operation),
        )
        .route(
            "/cluster/operations/{operation_id}/cancel",
            post(cancel_cluster_operation),
        )
        .route(
            "/cluster/moves",
            post(manage_cluster_with::<MoveClusterPartition>),
        )
        .route(
            "/cluster/evacuations",
            post(manage_cluster_with::<EvacuateClusterNode>),
        )
        .route(
            "/cluster/redistributions",
            post(manage_cluster_with::<RedistributeClusterNodes>),
        )
        .route(
            "/cluster/replacements",
            post(manage_cluster_with::<ReplaceClusterNode>),
        )
        .route(
            "/cluster/maintenance",
            post(manage_cluster_with::<MaintainClusterNode>),
        )
        .route(
            "/cluster/metadata/voters",
            post(manage_cluster_with::<PromoteMetadataVoters>),
        )
        .route(
            "/cluster/metadata/voters/remove",
            post(manage_cluster_with::<RemoveMetadataVoter>),
        )
        .merge(lifecycle_routes())
        .route_layer(from_fn_with_state(state, forward::forward_to_primary))
}

/// Release activation and the export and import actions of a cross-cluster
/// migration.
fn lifecycle_routes() -> Router<HttpState> {
    Router::new()
        .route(
            "/cluster/activations",
            post(manage_cluster_with::<ActivateRelease>),
        )
        .route(
            "/cluster/migrations",
            post(manage_cluster_with::<BeginMigration>),
        )
        .route(
            "/cluster/migrations/seal",
            post(manage_cluster_with::<SealMigration>),
        )
        .route(
            "/cluster/migrations/decisions",
            post(manage_cluster_with::<DecideMigration>),
        )
        .route("/cluster/imports", post(manage_cluster_with::<BeginImport>))
        .route(
            "/cluster/imports/prepare",
            post(manage_cluster_with::<PrepareImport>),
        )
        .route(
            "/cluster/imports/open",
            post(manage_cluster_with::<OpenImport>),
        )
}

/// Close the connection after a 413, which rejects its request body unread.
async fn close_on_payload_too_large(request: Request, next: Next) -> Response {
    let version = request.version();
    let response = next.run(request).await;
    if response.status() == StatusCode::PAYLOAD_TOO_LARGE {
        return close_connection(version, response);
    }
    response
}

/// Stamp `Connection: close` on a response that leaves its request body unread.
///
/// hyper decides to close only once it notices the dropped body, and that is
/// after the response head is already encoded: the reply advertises keep-alive,
/// the peer pools a connection the server has stopped reading, and the next
/// request sent on it dies on a clean EOF. A caller-set `Connection` is written
/// through untouched, so setting it here has the peer retire the connection.
///
/// HTTP/2 carries no connection-level headers, so h2 replies are left alone
/// rather than handed a header hyper would strip and warn about.
fn close_connection(version: Version, mut response: Response) -> Response {
    if version != Version::HTTP_2 {
        let _: Option<HeaderValue> = response
            .headers_mut()
            .insert(CONNECTION, HeaderValue::from_static("close"));
    }
    response
}

/// Merge the unauthenticated `/ui` static-asset surface when `web_ui` is set.
///
/// The caller merges this outermost - after `with_state`, the body limit, the
/// view-header layer, and CORS - mirroring the legacy server. Staying past the
/// view-header layer also keeps the cluster-internal view number off these
/// unauthenticated responses, just like the public probes above.
///
/// Without the `iggy-web` feature the assets are not compiled in, so an enabled
/// flag only warns instead of serving.
fn merge_web_ui(
    router: Router,
    web_ui: bool,
    #[cfg_attr(
        not(feature = "iggy-web"),
        expect(unused_variables, reason = "only the embedded UI reads it")
    )]
    metrics_endpoint: Option<&str>,
    #[cfg_attr(
        not(feature = "iggy-web"),
        expect(unused_variables, reason = "only the embedded UI reads it")
    )]
    oidc: Option<&OidcLogin>,
) -> Router {
    #[cfg(feature = "iggy-web")]
    let router = if web_ui {
        info!("Web UI enabled at /ui");
        router.merge(web::router(metrics_endpoint, oidc))
    } else {
        router
    };

    #[cfg(not(feature = "iggy-web"))]
    if web_ui {
        tracing::warn!(
            "Web UI is enabled in configuration (http.web_ui = true) but the server \
             was not compiled with 'iggy-web' feature. The Web UI will not be available. \
             To enable it, rebuild the server with: cargo build --features iggy-web"
        );
    }

    router
}

/// Build the [`CorsLayer`] from `[http.cors]`, porting the legacy server's
/// mapping: an empty origin list yields the tower-http default, a leading `*`
/// allows any origin (later entries are ignored), and anything else is an
/// explicit allow-list. Entries are trimmed and blank ones dropped, so a
/// placeholder like `[""]` maps to "none" rather than a parse error. Methods,
/// allowed headers, and exposed headers map the same way; any unparsable value
/// fails the build.
///
/// Combinations tower-http would reject by panicking (a `*` origin past the
/// first position, or `allow_credentials` with a wildcard origin, header, or
/// exposed-header list) are rejected here as configuration errors instead.
///
/// # Errors
///
/// Returns [`IggyError::InvalidConfiguration`] if an origin or header value is
/// not a valid header token, a method is not one of the standard HTTP verbs,
/// `*` appears past the first origin, or `allow_credentials` is combined with
/// a wildcard origin, header, or exposed-header list.
fn configure_cors(config: &HttpCorsConfig) -> Result<CorsLayer, IggyError> {
    let wildcard_origin = config
        .allowed_origins
        .first()
        .is_some_and(|origin| origin.trim() == "*");
    let allowed_origins = match config.allowed_origins.as_slice() {
        [] => AllowOrigin::default(),
        _ if wildcard_origin => AllowOrigin::any(),
        // `AllowOrigin::list` panics on a wildcard entry, so past the first
        // position `*` is a config mistake, not "any origin".
        origins if origins.iter().any(|origin| origin.trim() == "*") => {
            error!("invalid CORS allowed_origins: \"*\" is honored only as the first entry");
            return Err(IggyError::InvalidConfiguration);
        }
        origins => AllowOrigin::list(parse_cors_values::<HeaderValue>(origins, "origin")?),
    };
    let allowed_headers = parse_cors_values::<HeaderName>(&config.allowed_headers, "header")?;
    let exposed_headers =
        parse_cors_values::<HeaderName>(&config.exposed_headers, "exposed header")?;
    let allowed_methods = parse_cors_methods(&config.allowed_methods)?;

    // tower-http rejects credentials combined with any wildcard by panicking
    // once the layer is applied to the router; catch those combinations here
    // so they fail as configuration errors instead.
    if config.allow_credentials {
        let wildcard_field = if wildcard_origin {
            Some("allowed_origins")
        } else if is_wildcard_header_list(&allowed_headers) {
            Some("allowed_headers")
        } else if is_wildcard_header_list(&exposed_headers) {
            Some("exposed_headers")
        } else {
            None
        };
        if let Some(field) = wildcard_field {
            error!(
                "invalid CORS config: allow_credentials cannot be combined with wildcard {field}"
            );
            return Err(IggyError::InvalidConfiguration);
        }
    }

    Ok(CorsLayer::new()
        .allow_methods(allowed_methods)
        .allow_origin(allowed_origins)
        .allow_headers(allowed_headers)
        .expose_headers(exposed_headers)
        .allow_credentials(config.allow_credentials)
        .allow_private_network(config.allow_private_network))
}

/// Parse a CORS string list into header values or names, trimming entries and
/// skipping blank ones so a placeholder like `[""]` yields an empty set.
/// `label` names the field in the diagnostic log for an unparsable entry.
fn parse_cors_values<T>(values: &[String], label: &str) -> Result<Vec<T>, IggyError>
where
    T: FromStr,
    T::Err: Display,
{
    values
        .iter()
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
        .map(|value| {
            value.parse::<T>().map_err(|error| {
                error!(%value, %error, "invalid CORS {label}");
                IggyError::InvalidConfiguration
            })
        })
        .collect()
}

/// Map the configured method names onto the standard HTTP verbs, trimming
/// entries and skipping blank ones. A name outside the standard set is rejected
/// (rather than accepted as a custom method token) so a typo fails the config
/// loudly.
fn parse_cors_methods(methods: &[String]) -> Result<Vec<Method>, IggyError> {
    methods
        .iter()
        .map(|method| method.trim())
        .filter(|method| !method.is_empty())
        .map(|method| match method.to_uppercase().as_str() {
            "GET" => Ok(Method::GET),
            "POST" => Ok(Method::POST),
            "PUT" => Ok(Method::PUT),
            "DELETE" => Ok(Method::DELETE),
            "HEAD" => Ok(Method::HEAD),
            "OPTIONS" => Ok(Method::OPTIONS),
            "CONNECT" => Ok(Method::CONNECT),
            "PATCH" => Ok(Method::PATCH),
            "TRACE" => Ok(Method::TRACE),
            other => {
                error!(method = %other, "invalid CORS method");
                Err(IggyError::InvalidConfiguration)
            }
        })
        .collect()
}

/// The exact shape tower-http treats as a wildcard header set: a lone `*`.
/// (`["*", "x"]` joins to the literal value `*,x`, which is not a wildcard.)
fn is_wildcard_header_list(headers: &[HeaderName]) -> bool {
    matches!(headers, [only] if only.as_str() == "*")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cors_config() -> HttpCorsConfig {
        HttpCorsConfig {
            enabled: true,
            allowed_methods: vec!["GET".to_owned(), "POST".to_owned()],
            allowed_origins: vec!["*".to_owned()],
            allowed_headers: vec!["content-type".to_owned(), "authorization".to_owned()],
            exposed_headers: vec!["iggy-view".to_owned()],
            allow_credentials: false,
            allow_private_network: false,
        }
    }

    #[test]
    fn configure_cors_accepts_wildcard_origin() {
        assert!(configure_cors(&cors_config()).is_ok());
    }

    #[test]
    fn configure_cors_accepts_explicit_origins() {
        let config = HttpCorsConfig {
            allowed_origins: vec![
                "http://localhost:3000".to_owned(),
                "https://app.example.com".to_owned(),
            ],
            ..cors_config()
        };
        assert!(configure_cors(&config).is_ok());
    }

    #[test]
    fn configure_cors_accepts_credentials_with_explicit_origin() {
        let config = HttpCorsConfig {
            allowed_origins: vec!["https://app.example.com".to_owned()],
            allow_credentials: true,
            ..cors_config()
        };
        assert!(configure_cors(&config).is_ok());
    }

    #[test]
    fn configure_cors_skips_blank_entries() {
        // The shipped placeholder shape: a single empty string must map to an
        // empty set, not a parse error.
        let config = HttpCorsConfig {
            allowed_origins: vec!["https://app.example.com".to_owned()],
            exposed_headers: vec![String::new()],
            ..cors_config()
        };
        assert!(configure_cors(&config).is_ok());
    }

    #[test]
    fn configure_cors_accepts_wildcard_headers_without_credentials() {
        let config = HttpCorsConfig {
            allowed_headers: vec!["*".to_owned()],
            exposed_headers: vec!["*".to_owned()],
            ..cors_config()
        };
        assert!(configure_cors(&config).is_ok());
    }

    #[test]
    fn configure_cors_trims_entries() {
        let config = HttpCorsConfig {
            allowed_origins: vec![" https://app.example.com ".to_owned()],
            allowed_headers: vec![" content-type ".to_owned()],
            allowed_methods: vec![" get ".to_owned()],
            ..cors_config()
        };
        assert!(configure_cors(&config).is_ok());
    }

    #[test]
    fn configure_cors_rejects_wildcard_origin_after_first() {
        // tower-http's `AllowOrigin::list` panics on a wildcard entry; the
        // guard must turn it into a clean config error.
        let config = HttpCorsConfig {
            allowed_origins: vec!["https://app.example.com".to_owned(), "*".to_owned()],
            ..cors_config()
        };
        assert!(matches!(
            configure_cors(&config),
            Err(IggyError::InvalidConfiguration)
        ));
    }

    #[test]
    fn configure_cors_rejects_credentials_with_wildcard_origin() {
        // tower-http's `ensure_usable_cors_rules` panics on this combination
        // when the layer is applied; the guard must turn it into a clean
        // config error.
        let config = HttpCorsConfig {
            allow_credentials: true,
            ..cors_config()
        };
        assert!(matches!(
            configure_cors(&config),
            Err(IggyError::InvalidConfiguration)
        ));
    }

    #[test]
    fn configure_cors_rejects_credentials_with_wildcard_headers() {
        let config = HttpCorsConfig {
            allowed_origins: vec!["https://app.example.com".to_owned()],
            allowed_headers: vec!["*".to_owned()],
            allow_credentials: true,
            ..cors_config()
        };
        assert!(matches!(
            configure_cors(&config),
            Err(IggyError::InvalidConfiguration)
        ));
    }

    #[test]
    fn configure_cors_rejects_credentials_with_wildcard_exposed_headers() {
        let config = HttpCorsConfig {
            allowed_origins: vec!["https://app.example.com".to_owned()],
            exposed_headers: vec!["*".to_owned()],
            allow_credentials: true,
            ..cors_config()
        };
        assert!(matches!(
            configure_cors(&config),
            Err(IggyError::InvalidConfiguration)
        ));
    }

    #[test]
    fn configure_cors_rejects_invalid_origin() {
        let config = HttpCorsConfig {
            allowed_origins: vec!["http://bad\norigin".to_owned()],
            ..cors_config()
        };
        assert!(matches!(
            configure_cors(&config),
            Err(IggyError::InvalidConfiguration)
        ));
    }

    #[test]
    fn configure_cors_rejects_invalid_header() {
        let config = HttpCorsConfig {
            allowed_headers: vec!["invalid header".to_owned()],
            ..cors_config()
        };
        assert!(matches!(
            configure_cors(&config),
            Err(IggyError::InvalidConfiguration)
        ));
    }

    #[test]
    fn configure_cors_rejects_unknown_method() {
        let config = HttpCorsConfig {
            allowed_methods: vec!["FOOBAR".to_owned()],
            ..cors_config()
        };
        assert!(matches!(
            configure_cors(&config),
            Err(IggyError::InvalidConfiguration)
        ));
    }
}
