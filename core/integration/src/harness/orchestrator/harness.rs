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

use super::builder::TestHarnessBuilder;
use crate::harness::config::{ClientConfig, JWKS_ISSUER_USERNAME, JwksConfig};
use crate::harness::context::TestContext;
use crate::harness::error::TestBinaryError;
use crate::harness::fake_gcs::{self, FakeGcsBucket};
use crate::harness::floci::{self, FlociBucket};
use crate::harness::handle::{
    ClientBuilder, ClientHandle, ConnectorsRuntimeHandle, McpClient, McpHandle, ServerHandle,
    ServerLogs,
};
use crate::harness::peer_relay::{PeerRelays, PeerTraffic};
use crate::harness::traits::{Restartable, TestBinary};
use futures::executor::block_on;
use iggy::prelude::{ClientWrapper, IggyClient};
use iggy_common::Client;
use iggy_common::TransportProtocol;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::time::{sleep, timeout};
use tracing::warn;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

/// The setting that picks the tiered storage backend of a test server.
const TIERED_STORAGE_BACKEND: &str = "IGGY_TIERED_STORAGE_BACKEND";

/// Collected logs from all binaries in the harness.
#[derive(Debug)]
pub struct TestLogs {
    /// The logs of each server and its dependents, in node order.
    pub servers: Vec<ServerLogs>,
}

/// Orchestrates test binaries and clients for integration tests.
pub struct TestHarness {
    pub(super) context: Arc<TestContext>,
    pub(super) servers: Vec<ServerHandle>,
    pub(super) clients: Vec<ClientHandle>,
    pub(super) client_configs: Vec<ClientConfig>,
    pub(super) primary_transport: Option<TransportProtocol>,
    pub(super) primary_client_config: Option<ClientConfig>,
    pub(super) jwks_config: Option<JwksConfig>,
    pub(super) jwks_server: Option<MockServer>,
    pub(super) floci_bucket: Option<FlociBucket>,
    pub(super) gcs_bucket: Option<FakeGcsBucket>,
    pub(super) started: bool,
    pub(super) peer_relays: Option<PeerRelays>,
}

impl std::fmt::Debug for TestHarness {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let has_mcp = self.servers.iter().any(|s| s.mcp().is_some());
        let has_connectors = self
            .servers
            .iter()
            .any(|s| s.connectors_runtime().is_some());
        f.debug_struct("TestHarness")
            .field("test_name", &self.context.test_name())
            .field("started", &self.started)
            .field("server_count", &self.servers.len())
            .field("has_mcp", &has_mcp)
            .field("has_connectors_runtime", &has_connectors)
            .field("client_count", &self.clients.len())
            .finish_non_exhaustive()
    }
}

impl TestHarness {
    /// A builder with no server and no client, and cleanup on.
    #[must_use]
    pub fn builder() -> TestHarnessBuilder {
        TestHarnessBuilder::default()
    }

    /// Start all configured binaries and create clients.
    ///
    /// # Errors
    ///
    /// - [`TestBinaryError::AlreadyStarted`] when the harness runs.
    /// - [`TestBinaryError::InvalidState`] when the JWKS file cannot be read,
    ///   a cluster is not ready after three attempts, or the first server does
    ///   not serve the transport of a configured client.
    /// - [`TestBinaryError::FixtureSetup`] when a tiered storage bucket cannot
    ///   be made.
    /// - The errors of [`TestBinary::start`] of a server. The servers that
    ///   started are stopped first.
    /// - The errors of [`ServerHandle::start_dependents`] and of the connect
    ///   of a configured client.
    pub async fn start(&mut self) -> Result<(), TestBinaryError> {
        self.start_internal(
            None::<
                fn(
                    IggyClient,
                )
                    -> std::future::Ready<Result<(), Box<dyn std::error::Error + Send + Sync>>>,
            >,
        )
        .await
    }

    /// Start all configured binaries with a seed function that runs before dependent binaries.
    ///
    /// The seed function is called after the server starts but before MCP and connector,
    /// allowing streams/topics to be created that dependent binaries may need.
    ///
    /// # Errors
    ///
    /// The errors of [`Self::start`], the errors of [`Self::tcp_root_client`]
    /// for the client of the seed, and [`TestBinaryError::SeedFailed`] when
    /// `seed` fails.
    pub async fn start_with_seed<F, Fut>(&mut self, seed: F) -> Result<(), TestBinaryError>
    where
        F: FnOnce(IggyClient) -> Fut,
        Fut: std::future::Future<Output = Result<(), Box<dyn std::error::Error + Send + Sync>>>,
    {
        self.start_internal(Some(seed)).await
    }

    async fn start_internal<F, Fut>(&mut self, seed: Option<F>) -> Result<(), TestBinaryError>
    where
        F: FnOnce(IggyClient) -> Fut,
        Fut: std::future::Future<Output = Result<(), Box<dyn std::error::Error + Send + Sync>>>,
    {
        if self.started {
            return Err(TestBinaryError::AlreadyStarted);
        }

        self.start_jwks_server().await?;
        self.attach_tiered_storage_buckets().await?;
        self.start_servers().await?;

        if let Some(seed_fn) = seed {
            let client = self.tcp_root_client().await?;
            seed_fn(client)
                .await
                .map_err(|e| TestBinaryError::SeedFailed(e.to_string()))?;
        }

        self.start_dependents().await?;
        self.create_clients().await?;

        self.started = true;
        Ok(())
    }

    /// Starts the mock JWKS server when the config enables it, and makes
    /// every server trust its issuer.
    async fn start_jwks_server(&mut self) -> Result<(), TestBinaryError> {
        if let Some(jwks_config) = &self.jwks_config
            && jwks_config.enabled
        {
            let mock_server = MockServer::start().await;

            if let Some(store_path) = &jwks_config.store_path {
                let content = std::fs::read_to_string(store_path).map_err(|e| {
                    TestBinaryError::InvalidState {
                        message: format!("Failed to read JWKS file at {store_path}: {e}"),
                    }
                })?;

                Mock::given(method("GET"))
                    .and(path("/.well-known/jwks.json"))
                    .respond_with(ResponseTemplate::new(200).set_body_string(content))
                    .mount(&mock_server)
                    .await;
            }

            let jwks_url = format!("{}/.well-known/jwks.json", mock_server.uri());
            let issuer = jwks_config
                .issuer_url
                .as_deref()
                .unwrap_or("https://test-issuer.com");

            for server in &mut self.servers {
                server.add_env("IGGY_HTTP_JWT_TRUSTED_ISSUERS_0_ISSUER", issuer);
                server.add_env(
                    "IGGY_HTTP_JWT_TRUSTED_ISSUERS_0_JWKS_URL",
                    jwks_url.as_str(),
                );
                server.add_env("IGGY_HTTP_JWT_TRUSTED_ISSUERS_0_AUDIENCE", "iggy");
                server.add_env(
                    "IGGY_HTTP_JWT_TRUSTED_ISSUERS_0_USERNAME",
                    JWKS_ISSUER_USERNAME,
                );
            }

            self.jwks_server = Some(mock_server);
        }
        Ok(())
    }

    /// Makes the bucket of each tiered storage backend that a server uses and
    /// points every server at it, unless the test set the value itself.
    async fn attach_tiered_storage_buckets(&mut self) -> Result<(), TestBinaryError> {
        // Every node of a cluster reaches the same store, so they share one
        // bucket. A value that the test set stays.
        if self.servers.iter().any(|server| {
            server
                .env(TIERED_STORAGE_BACKEND)
                .is_some_and(|backend| backend.eq_ignore_ascii_case("s3"))
        }) {
            let bucket = floci::new_bucket().await?;
            for server in &mut self.servers {
                for (key, value) in bucket.server_envs() {
                    if server.env(key).is_none() {
                        server.add_env(key, value);
                    }
                }
            }
            self.floci_bucket = Some(bucket);
        }
        if self.servers.iter().any(|server| {
            server
                .env(TIERED_STORAGE_BACKEND)
                .is_some_and(|backend| backend.eq_ignore_ascii_case("gcs"))
        }) {
            let bucket = fake_gcs::new_bucket().await?;
            for server in &mut self.servers {
                for (key, value) in bucket.server_envs() {
                    if server.env(key).is_none() {
                        server.add_env(key, value);
                    }
                }
            }
            self.gcs_bucket = Some(bucket);
        }
        Ok(())
    }

    /// Starts every server and waits until the cluster is ready, with
    /// retries.
    async fn start_servers(&mut self) -> Result<(), TestBinaryError> {
        // Cluster startup can hit a transient replica-handshake blip that
        // leaves the mesh incomplete (a peer link drops mid-handshake, so a
        // node never reaches "all peers connected"). Rather than fail the whole
        // test on a startup blip, retry spawn + mesh-readiness a few times,
        // tearing down and respawning between attempts. `ServerHandle::start`
        // truncates the captured stdout (`File::create`), so the readiness
        // log-grep never matches a stale marker from a prior attempt.
        {
            const CLUSTER_STARTUP_ATTEMPTS: usize = 3;
            for attempt in 1..=CLUSTER_STARTUP_ATTEMPTS {
                let mut spawn_error = None;
                for server in &mut self.servers {
                    if let Err(error) = server.start() {
                        spawn_error = Some(error);
                        break;
                    }
                }
                if let Some(error) = spawn_error {
                    // Mirror the not-ready arm below: never bail with earlier
                    // nodes of this attempt still running.
                    for server in &mut self.servers {
                        let _ = server.stop();
                    }
                    return Err(error);
                }
                match self.wait_for_cluster_ready().await {
                    Ok(()) => break,
                    Err(error) if attempt < CLUSTER_STARTUP_ATTEMPTS => {
                        warn!(
                            attempt,
                            max_attempts = CLUSTER_STARTUP_ATTEMPTS,
                            error = %error,
                            "cluster not ready; tearing down and respawning"
                        );
                        for server in &mut self.servers {
                            let _ = server.stop();
                        }
                        sleep(Duration::from_millis(500)).await;
                    }
                    Err(error) => return Err(error),
                }
            }
        }
        Ok(())
    }

    async fn wait_for_cluster_ready(&self) -> Result<(), TestBinaryError> {
        const CLUSTER_READY_TIMEOUT: Duration = Duration::from_secs(15);

        {
            if self.servers.len() <= 1 {
                return Ok(());
            }

            let deadline = Instant::now() + CLUSTER_READY_TIMEOUT;

            // Wait for the full replica mesh BEFORE the login probe below.
            // The probe is the cluster's first metadata op; if it commits
            // while a replica is still joining the mesh, that replica misses
            // the op and -- with no log-repair path yet -- wedges, dropping
            // every later op as a gap. Gating on all nodes meshed means the
            // test runs against a fully constructed cluster with no late
            // joiners.
            self.wait_for_every_node(
                deadline,
                ServerHandle::replica_mesh_complete,
                "VSR replica mesh to form",
            )
            .await?;
            // Admission needs a probe round, not an op. A backup credits a
            // probe only after applying the commit it carries, so the login
            // waits until then instead of racing it.
            self.wait_for_every_node(
                deadline,
                ServerHandle::partition_admission_open,
                "partition admission to open",
            )
            .await?;

            self.wait_for_login_ready(deadline).await
        }
    }

    async fn wait_for_every_node(
        &self,
        deadline: Instant,
        ready: fn(&ServerHandle) -> bool,
        what: &str,
    ) -> Result<(), TestBinaryError> {
        const RETRY_INTERVAL: Duration = Duration::from_millis(200);

        while Instant::now() < deadline && !self.servers.iter().all(ready) {
            sleep(RETRY_INTERVAL).await;
        }
        if self.servers.iter().all(ready) {
            return Ok(());
        }
        let per_node: Vec<String> = self
            .servers
            .iter()
            .enumerate()
            .map(|(i, s)| format!("node{i}={}", ready(s)))
            .collect();
        Err(TestBinaryError::InvalidState {
            message: format!(
                "Timed out waiting for {what} on all nodes [{}]",
                per_node.join(", ")
            ),
        })
    }

    /// Poll a root login until one succeeds or `deadline` passes.
    ///
    /// A root login is a replicated `Register`, so it cannot commit without a
    /// commit quorum. One succeeding is therefore direct evidence that the
    /// nodes which ARE up formed a working quorum, which is what the mesh
    /// marker cannot tell you: that marker only reports peer TCP links, and
    /// `mesh_expected_peers` counts every CONFIGURED peer, so a deliberately
    /// partial cluster never emits it however healthy its quorum is.
    async fn wait_for_login_ready(&self, deadline: Instant) -> Result<(), TestBinaryError> {
        const RETRY_INTERVAL: Duration = Duration::from_millis(200);
        const LOGIN_ATTEMPT_TIMEOUT: Duration = Duration::from_millis(750);

        let mut last_error = None;
        while Instant::now() < deadline {
            match timeout(LOGIN_ATTEMPT_TIMEOUT, self.tcp_root_client()).await {
                Ok(Ok(client)) => {
                    let _ = client.disconnect().await;
                    return Ok(());
                }
                Ok(Err(error)) => {
                    last_error = Some(error.to_string());
                    sleep(RETRY_INTERVAL).await;
                }
                Err(_) => {
                    last_error = Some("login attempt timed out".to_string());
                    sleep(RETRY_INTERVAL).await;
                }
            }
        }

        Err(TestBinaryError::InvalidState {
            message: format!(
                "Timed out waiting for VSR cluster readiness: {}",
                last_error.unwrap_or_else(|| "unknown error".to_string())
            ),
        })
    }

    /// Spawn only the nodes at `indexes` and wait for them to form a quorum.
    ///
    /// The counterpart of [`Self::start`] for boot-ordering tests: it models a
    /// cluster that begins serving before every configured node has arrived,
    /// which is what production does (nothing in the server's bootstrap waits
    /// for peers) and what `start` deliberately does not.
    ///
    /// Readiness is a root login succeeding, not the all-nodes mesh gate
    /// `start` uses: `mesh_expected_peers` counts every CONFIGURED peer, so a
    /// deliberately partial cluster never reports a complete mesh however
    /// healthy its quorum is. A login is a replicated `Register` and cannot
    /// commit without quorum, which is the stronger signal anyway.
    ///
    /// Dependents (MCP, connectors runtime) and the configured clients are NOT
    /// started: their addresses resolve against nodes this call deliberately
    /// left down. Bring the rest up with [`Self::start_node`] and build clients
    /// per node with [`Self::root_client_for_node`].
    ///
    /// # Errors
    ///
    /// [`TestBinaryError::AlreadyStarted`] when the harness runs,
    /// [`TestBinaryError::MissingServer`] when an index names no node, the
    /// errors of [`TestBinary::start`] of a node, and
    /// [`TestBinaryError::InvalidState`] when no root login succeeds within
    /// 15 s.
    pub async fn start_nodes(&mut self, indexes: &[usize]) -> Result<(), TestBinaryError> {
        const READY_TIMEOUT: Duration = Duration::from_secs(15);

        if self.started {
            return Err(TestBinaryError::AlreadyStarted);
        }

        for &index in indexes {
            let server = self
                .servers
                .get_mut(index)
                .ok_or(TestBinaryError::MissingServer)?;
            server.start()?;
        }
        self.started = true;

        let deadline = Instant::now() + READY_TIMEOUT;
        self.wait_for_login_ready(deadline).await
    }

    /// Add `server`, a node outside the roster such as one from
    /// [`ServerHandle::joiner`], without starting it. Returns its index for
    /// [`Self::node`] and [`Self::start_node`].
    pub fn add_node(&mut self, server: ServerHandle) -> usize {
        self.servers.push(server);
        self.servers.len() - 1
    }

    /// Spawn one node into an already-running cluster, without waiting for it.
    ///
    /// The late-joiner half of [`Self::start_nodes`]. No readiness wait: what
    /// "ready" means for a node joining an established cluster is the caller's
    /// question (rejoin at the live view, journal repair, state transfer), and
    /// each has its own observable.
    ///
    /// # Errors
    ///
    /// [`TestBinaryError::MissingServer`] when `index` names no node, and the
    /// errors of [`TestBinary::start`].
    pub fn start_node(&mut self, index: usize) -> Result<(), TestBinaryError> {
        let server = self
            .servers
            .get_mut(index)
            .ok_or(TestBinaryError::MissingServer)?;
        server.start()
    }

    async fn start_dependents(&mut self) -> Result<(), TestBinaryError> {
        for server in &mut self.servers {
            server.start_dependents().await?;
        }
        Ok(())
    }

    /// Stop all binaries and disconnect clients.
    ///
    /// # Errors
    ///
    /// The first error of [`ServerHandle::stop_dependents`] or
    /// [`TestBinary::stop`]. It returns at once, so the nodes that it did not
    /// reach yet keep running.
    pub async fn stop(&mut self) -> Result<(), TestBinaryError> {
        for client in &mut self.clients {
            client.disconnect().await;
        }
        self.clients.clear();

        for server in self.servers.iter_mut().rev() {
            server.stop_dependents()?;
            server.stop()?;
        }

        self.started = false;
        Ok(())
    }

    /// Stop every node at once: disconnect clients, stop dependents, send
    /// SIGTERM to every running server, then wait for each in index order
    /// with the usual grace and SIGKILL escalation. Each server's
    /// [`ServerHandle::last_stop`] records its outcome.
    ///
    /// [`Self::stop`] stops one node at a time, so each later node shuts down
    /// after its peers are already gone and its stop measures a different
    /// shutdown from the first node's. Signalling every node first gives
    /// every node the same one.
    ///
    /// # Errors
    ///
    /// The first error of [`ServerHandle::stop_dependents`] or
    /// [`TestBinary::stop`]. The steps after the failed one do not run.
    pub async fn stop_all_at_once(&mut self) -> Result<(), TestBinaryError> {
        for client in &mut self.clients {
            client.disconnect().await;
        }
        self.clients.clear();

        for server in &mut self.servers {
            server.stop_dependents()?;
        }
        for server in &mut self.servers {
            server.signal_stop();
        }
        for server in &mut self.servers {
            server.stop()?;
        }

        self.started = false;
        Ok(())
    }

    /// Restart the node at index 0 and reconnect all clients. Index 0 is not
    /// "the primary" (see [`Self::running_server`]); use
    /// [`Self::restart_node`] to name a different one.
    ///
    /// # Errors
    ///
    /// [`TestBinaryError::MissingServer`] without servers, the errors of
    /// [`Restartable::restart`], and the errors of [`ClientHandle::connect`]
    /// for the first client that fails.
    pub async fn restart_server(&mut self) -> Result<(), TestBinaryError> {
        if self.servers.is_empty() {
            return Err(TestBinaryError::MissingServer);
        }

        for client in &mut self.clients {
            client.disconnect().await;
        }

        self.servers[0].restart()?;

        self.update_client_addresses();
        for client in &mut self.clients {
            client.connect().await?;
        }

        Ok(())
    }

    /// Restart node `index` with its data directory INTACT, so it rejoins the
    /// still-live cluster from its own recovered state (superblock, segments,
    /// offset files). The counterpart of
    /// [`Self::restart_node_from_clean_slate`] for the crash-and-return
    /// shape rather than the provisioned-replacement one.
    ///
    /// # Errors
    ///
    /// [`TestBinaryError::MissingServer`] when `index` names no node, and the
    /// errors of [`TestBinary::stop`] and [`TestBinary::start`].
    pub fn restart_node(&mut self, index: usize) -> Result<(), TestBinaryError> {
        let server = self
            .servers
            .get_mut(index)
            .ok_or(TestBinaryError::MissingServer)?;
        server.stop()?;
        server.start()
    }

    /// Restart node `index` with its data intact and `args` on this start only.
    ///
    /// # Errors
    ///
    /// [`TestBinaryError::MissingServer`] when `index` names no node, and the
    /// errors of [`TestBinary::stop`] and [`TestBinary::start`].
    pub fn restart_node_with_args(
        &mut self,
        index: usize,
        args: &[&str],
    ) -> Result<(), TestBinaryError> {
        let server = self
            .servers
            .get_mut(index)
            .ok_or(TestBinaryError::MissingServer)?;
        server.stop()?;
        server.set_extra_args(args.iter().map(ToString::to_string).collect());
        let started = server.start();
        server.set_extra_args(Vec::new());
        started
    }

    /// Restart node `index` with its data directory wiped, so it rejoins the
    /// still-live cluster as a fresh replica with no local history. The other
    /// nodes stay up throughout (they hold quorum and keep committing), which
    /// is the late-joiner / provisioned-replacement scenario rather than a
    /// full-cluster restart. Clients are left connected to their own nodes.
    ///
    /// # Errors
    ///
    /// [`TestBinaryError::MissingServer`] when `index` names no node, and the
    /// errors of [`ServerHandle::restart_from_clean_slate`].
    pub fn restart_node_from_clean_slate(&mut self, index: usize) -> Result<(), TestBinaryError> {
        let server = self
            .servers
            .get_mut(index)
            .ok_or(TestBinaryError::MissingServer)?;
        server.restart_from_clean_slate()
    }

    /// Stop node `index` and leave it down. The surviving nodes keep quorum
    /// (in a 3-node cluster, 2 of 3), and if the stopped node was the primary
    /// they elect a new one, advancing the view. Pairs with
    /// [`Self::restart_node_from_clean_slate`] to model a node that misses an
    /// election entirely and rejoins at a stale view.
    ///
    /// # Errors
    ///
    /// [`TestBinaryError::MissingServer`] when `index` names no node, and the
    /// errors of [`TestBinary::stop`].
    pub fn stop_node(&mut self, index: usize) -> Result<(), TestBinaryError> {
        let server = self
            .servers
            .get_mut(index)
            .ok_or(TestBinaryError::MissingServer)?;
        server.stop()
    }

    /// SIGKILL node `index` and leave it down: the crash counterpart of
    /// [`Self::stop_node`]. No shutdown hook runs, so nothing buffered in
    /// process memory reaches disk. Restart via [`Self::restart_node`] to
    /// exercise crash recovery.
    ///
    /// # Errors
    ///
    /// [`TestBinaryError::MissingServer`] when `index` names no node, and the
    /// errors of [`ServerHandle::kill`].
    pub fn kill_node(&mut self, index: usize) -> Result<(), TestBinaryError> {
        let server = self
            .servers
            .get_mut(index)
            .ok_or(TestBinaryError::MissingServer)?;
        server.kill()
    }

    /// SIGKILL EVERY node, in ascending index order: the whole-cluster
    /// crash shape, versus [`Self::restart_cluster`]'s graceful
    /// stop-all-then-start-all. The kills spread over at most a couple hundred
    /// milliseconds (a watchdog join plus a reap each), far below the 5s
    /// heartbeat timeout, so no election starts between them. SIGKILL leaves
    /// the page cache intact, so this is a process crash, not a power loss:
    /// a write that reached the kernel survives without an fsync. Restart via
    /// [`Self::restart_cluster`].
    ///
    /// # Errors
    ///
    /// [`TestBinaryError::MissingServer`] without servers, and the errors of
    /// [`ServerHandle::kill`].
    pub fn kill_cluster(&mut self) -> Result<(), TestBinaryError> {
        if self.servers.is_empty() {
            return Err(TestBinaryError::MissingServer);
        }
        for server in &mut self.servers {
            server.kill()?;
        }
        Ok(())
    }

    /// Restart EVERY node and reconnect all clients: the full-cluster
    /// restart path, where no settled primary survives to answer the rejoin
    /// probes and the replicas must fall back to an election among their
    /// recovered logs. All nodes stop BEFORE any starts, so no rejoiner can
    /// lean on a still-live peer (that would be a rolling restart).
    ///
    /// # Errors
    ///
    /// [`TestBinaryError::MissingServer`] without servers, the first error of
    /// [`ServerHandle::stop_dependents`], [`TestBinary::stop`] or
    /// [`Restartable::restart`], and the errors of [`ClientHandle::connect`]
    /// for the first client that fails.
    pub async fn restart_cluster(&mut self) -> Result<(), TestBinaryError> {
        if self.servers.is_empty() {
            return Err(TestBinaryError::MissingServer);
        }

        for client in &mut self.clients {
            client.disconnect().await;
        }

        for server in self.servers.iter_mut().rev() {
            server.stop_dependents()?;
            server.stop()?;
        }
        for server in &mut self.servers {
            server.restart()?;
        }

        self.update_client_addresses();
        for client in &mut self.clients {
            client.connect().await?;
        }

        Ok(())
    }

    /// The node client helpers dial when the caller names none: node 0 while
    /// it is alive, otherwise the lowest-indexed node whose process is.
    ///
    /// Index 0 is a default, not a role. It carries no leadership: the
    /// metadata primary is `view % replica_count` and moves on every
    /// election, and the SDK redirects to whoever that is on connect. Pinning
    /// these helpers to node 0 meant every client helper failed outright once
    /// a test stopped it, which is why cluster tests reach for
    /// [`Self::root_client_for_node`] instead. Preferring 0 keeps the common
    /// case deterministic; falling through keeps the harness usable with it
    /// down.
    ///
    /// # Errors
    ///
    /// [`TestBinaryError::MissingServer`] when no server is configured or none
    /// runs.
    pub fn running_server(&self) -> Result<&ServerHandle, TestBinaryError> {
        if self.servers.is_empty() {
            return Err(TestBinaryError::MissingServer);
        }
        self.servers
            .iter()
            .find(|server| server.is_running())
            .ok_or(TestBinaryError::MissingServer)
    }

    /// Get reference to the node at index 0.
    ///
    /// Index 0 is not "the primary": see [`Self::running_server`]. Use
    /// [`Self::node`] when the index matters and `running_server` when any
    /// live node will do.
    ///
    /// # Panics
    ///
    /// When no server is configured.
    pub fn server(&self) -> &ServerHandle {
        self.servers.first().expect("No servers configured")
    }

    /// Get mutable reference to the node at index 0. Index 0 is not "the
    /// primary": see [`Self::running_server`].
    ///
    /// # Panics
    ///
    /// When no server is configured.
    pub fn server_mut(&mut self) -> &mut ServerHandle {
        self.servers.first_mut().expect("No servers configured")
    }

    /// Get reference to a specific server node by index (for clusters).
    ///
    /// # Panics
    ///
    /// When `index` names no node.
    pub fn node(&self, index: usize) -> &ServerHandle {
        self.servers.get(index).unwrap_or_else(|| {
            panic!(
                "Node {} not configured (cluster has {} nodes)",
                index,
                self.servers.len()
            )
        })
    }

    /// Get mutable reference to a specific server node by index (for clusters).
    ///
    /// # Panics
    ///
    /// When `index` names no node.
    pub fn node_mut(&mut self, index: usize) -> &mut ServerHandle {
        let len = self.servers.len();
        self.servers
            .get_mut(index)
            .unwrap_or_else(|| panic!("Node {index} not configured (cluster has {len} nodes)"))
    }

    /// Get reference to all servers.
    pub fn all_servers(&self) -> &[ServerHandle] {
        &self.servers
    }

    /// Cut every replica-to-replica link of node `index`: the live
    /// connections through its relays are dropped and new ones are closed
    /// until [`Self::heal_node`]. The node keeps running and its client ports
    /// stay reachable, so clients still talk to it. Idempotent. Needs
    /// [`TestHarnessBuilder::peer_relays`].
    ///
    /// The fault is a connection-reset partition, not a silent packet drop:
    /// each side sees EOF or a reset at once and redials, and every redial is
    /// closed on accept. A link to another isolated node stays cut until both
    /// ends are healed.
    ///
    /// # Errors
    ///
    /// [`TestBinaryError::InvalidState`] without peer relays, and
    /// [`TestBinaryError::MissingServer`] when `index` names no node.
    pub fn isolate_node(&self, index: usize) -> Result<(), TestBinaryError> {
        self.peer_relays()?.cut_node(index)
    }

    /// Restore every replica-to-replica link of node `index` that
    /// [`Self::isolate_node`] cut. Idempotent.
    ///
    /// # Errors
    ///
    /// [`TestBinaryError::InvalidState`] without peer relays, and
    /// [`TestBinaryError::MissingServer`] when `index` names no node.
    pub fn heal_node(&self, index: usize) -> Result<(), TestBinaryError> {
        self.peer_relays()?.heal_node(index)
    }

    /// Close one live replica connection that node `from` dialed to node
    /// `to`. The link stays up, so the redial goes through. Only a lower
    /// index dials a higher one. Needs [`TestHarnessBuilder::peer_relays`].
    ///
    /// # Errors
    ///
    /// [`TestBinaryError::InvalidState`] without peer relays, and
    /// [`TestBinaryError::MissingServer`] when no link runs from `from` to
    /// `to`.
    pub fn drop_peer_connection(&self, from: usize, to: usize) -> Result<(), TestBinaryError> {
        self.peer_relays()?.drop_connection(from, to)
    }

    /// Hold every byte that node `from` sends to node `to` over their replica
    /// links for `one_way` before it arrives. The other direction stays
    /// prompt, and the bytes of each connection keep their order. A change
    /// applies to what live connections read from then on: bytes read before
    /// keep the time they were due, and later bytes wait behind them, so a
    /// zero delay delivers at once only after the queued bytes arrived.
    /// Needs [`TestHarnessBuilder::peer_relays`].
    ///
    /// # Errors
    ///
    /// [`TestBinaryError::InvalidState`] without peer relays, and
    /// [`TestBinaryError::MissingServer`] when no link runs between `from`
    /// and `to`.
    pub fn delay_peer_link(
        &self,
        from: usize,
        to: usize,
        one_way: Duration,
    ) -> Result<(), TestBinaryError> {
        self.peer_relays()?.delay(from, to, one_way)
    }

    /// The frames that crossed every replica link from node `from` to node
    /// `to` since the cluster started. Needs [`TestHarnessBuilder::peer_relays`].
    ///
    /// # Errors
    ///
    /// [`TestBinaryError::InvalidState`] without peer relays.
    pub fn peer_traffic(&self, from: usize, to: usize) -> Result<PeerTraffic, TestBinaryError> {
        Ok(self.peer_relays()?.traffic(from, to))
    }

    fn peer_relays(&self) -> Result<&PeerRelays, TestBinaryError> {
        self.peer_relays
            .as_ref()
            .ok_or_else(|| TestBinaryError::InvalidState {
                message: "peer links are not relayed; build the harness with peer_relays()"
                    .to_string(),
            })
    }

    /// The Floci bucket that the harness made for a server with the `s3`
    /// tiered storage backend, `None` for any other server.
    pub const fn tiered_storage_bucket(&self) -> Option<&FlociBucket> {
        self.floci_bucket.as_ref()
    }

    /// The fake-gcs-server bucket that the harness made for a server with
    /// the `gcs` tiered storage backend, `None` for any other server.
    pub const fn gcs_bucket(&self) -> Option<&FakeGcsBucket> {
        self.gcs_bucket.as_ref()
    }

    /// Number of requests the trusted-issuer JWKS mock has served, or 0 when no
    /// JWKS mock is configured. Lets a test bound the server's outbound JWKS
    /// fetches (e.g. assert an unknown-`kid` flood does not amplify).
    pub async fn jwks_request_count(&self) -> usize {
        match &self.jwks_server {
            Some(server) => server
                .received_requests()
                .await
                .map_or(0, |reqs| reqs.len()),
            None => 0,
        }
    }

    /// Get the number of server nodes (1 for single server, N for cluster).
    pub const fn cluster_size(&self) -> usize {
        self.servers.len()
    }

    /// Get the first client (panics if no clients configured).
    ///
    /// # Panics
    ///
    /// When no client is configured or the first client is not connected.
    pub fn client(&self) -> &ClientWrapper {
        self.clients
            .first()
            .expect("No clients configured")
            .inner()
            .expect("Client not connected")
    }

    /// Get all client handles.
    pub fn clients(&self) -> &[ClientHandle] {
        &self.clients
    }

    /// Get mutable reference to all client handles.
    pub fn clients_mut(&mut self) -> &mut [ClientHandle] {
        &mut self.clients
    }

    /// Get the MCP handle from the primary server if configured.
    ///
    /// MCP is attached to the primary (first) server for both single-server and
    /// cluster setups (see the builder), so this returns the primary's handle in
    /// either case.
    pub fn mcp(&self) -> Option<&McpHandle> {
        self.servers.first().and_then(|s| s.mcp())
    }

    /// Create an MCP client (convenience method). Targets the primary's MCP
    /// handle, for both single-server and cluster setups.
    ///
    /// # Errors
    ///
    /// [`TestBinaryError::MissingMcp`] without MCP, and the errors of
    /// [`McpHandle::create_client`].
    pub async fn mcp_client(&self) -> Result<McpClient, TestBinaryError> {
        self.mcp()
            .ok_or(TestBinaryError::MissingMcp)?
            .create_client()
            .await
    }

    /// Get the connectors runtime handle if configured. Targets the primary's
    /// handle, for both single-server and cluster setups (the builder attaches
    /// the runtime to node 0, mirroring `mcp()`).
    pub fn connectors_runtime(&self) -> Option<&ConnectorsRuntimeHandle> {
        self.servers.first().and_then(|s| s.connectors_runtime())
    }

    /// Get the test directory path.
    pub fn test_dir(&self) -> &Path {
        self.context.base_dir()
    }

    /// Collect logs from all binaries.
    pub fn collect_logs(&self) -> TestLogs {
        TestLogs {
            servers: self
                .servers
                .iter()
                .map(ServerHandle::collect_all_logs)
                .collect(),
        }
    }

    /// A new client for `transport`, logged in as root, on
    /// [`Self::running_server`].
    ///
    /// # Errors
    ///
    /// [`TestBinaryError::MissingServer`] when no server runs, and the errors
    /// of [`ClientBuilder::connect`].
    pub async fn root_client_for(
        &self,
        transport: TransportProtocol,
    ) -> Result<IggyClient, TestBinaryError> {
        self.client_builder_for(transport)?
            .with_root_login()
            .connect()
            .await
    }

    /// Root-authenticated TCP client bound to ONE node of a cluster, unlike
    /// [`Self::root_client_for`], which always targets node 0.
    ///
    /// # Errors
    ///
    /// [`TestBinaryError::MissingServer`] when `index` is out of range, or the
    /// underlying connect/login failure.
    pub async fn root_client_for_node(&self, index: usize) -> Result<IggyClient, TestBinaryError> {
        self.servers
            .get(index)
            .ok_or(TestBinaryError::MissingServer)?
            .tcp_client()?
            .with_root_login()
            .connect()
            .await
    }

    /// A client builder for `transport` on [`Self::running_server`]. It does
    /// not log in.
    ///
    /// # Errors
    ///
    /// [`TestBinaryError::MissingServer`] when no server runs.
    pub fn client_builder_for(
        &self,
        transport: TransportProtocol,
    ) -> Result<ClientBuilder, TestBinaryError> {
        let server = self.running_server()?;
        match transport {
            TransportProtocol::Tcp => server.tcp_client(),
            TransportProtocol::Http => server.http_client(),
            TransportProtocol::Quic => server.quic_client(),
            TransportProtocol::WebSocket => server.websocket_client(),
        }
    }

    /// Create multiple root clients for the specified transport.
    ///
    /// # Errors
    ///
    /// The errors of [`Self::root_client_for`], for the first client that
    /// fails.
    pub async fn root_clients_for(
        &self,
        transport: TransportProtocol,
        count: usize,
    ) -> Result<Vec<IggyClient>, TestBinaryError> {
        let mut clients = Vec::with_capacity(count);
        for _ in 0..count {
            clients.push(self.root_client_for(transport).await?);
        }
        Ok(clients)
    }

    /// Create a new unauthenticated client for the specified transport.
    ///
    /// # Errors
    ///
    /// [`TestBinaryError::MissingServer`] when no server runs, and the errors
    /// of [`ClientBuilder::connect`].
    pub async fn new_client_for(
        &self,
        transport: TransportProtocol,
    ) -> Result<IggyClient, TestBinaryError> {
        let server = self.running_server()?;
        let builder = match transport {
            TransportProtocol::Tcp => server.tcp_client()?,
            TransportProtocol::Http => server.http_client()?,
            TransportProtocol::Quic => server.quic_client()?,
            TransportProtocol::WebSocket => server.websocket_client()?,
        };
        builder.connect().await
    }

    /// A new TCP client logged in as root.
    ///
    /// # Errors
    ///
    /// [`TestBinaryError::MissingServer`] when no server runs, and the errors
    /// of [`ClientBuilder::connect`].
    pub async fn tcp_root_client(&self) -> Result<IggyClient, TestBinaryError> {
        self.root_client_for(TransportProtocol::Tcp).await
    }

    /// A new HTTP client logged in as root.
    ///
    /// # Errors
    ///
    /// [`TestBinaryError::MissingServer`] when no server runs, and the errors
    /// of [`ClientBuilder::connect`].
    pub async fn http_root_client(&self) -> Result<IggyClient, TestBinaryError> {
        self.root_client_for(TransportProtocol::Http).await
    }

    /// A new QUIC client logged in as root.
    ///
    /// # Errors
    ///
    /// [`TestBinaryError::MissingServer`] when no server runs, and the errors
    /// of [`ClientBuilder::connect`].
    pub async fn quic_root_client(&self) -> Result<IggyClient, TestBinaryError> {
        self.root_client_for(TransportProtocol::Quic).await
    }

    /// A new WebSocket client logged in as root.
    ///
    /// # Errors
    ///
    /// [`TestBinaryError::MissingServer`] when no server runs, and the errors
    /// of [`ClientBuilder::connect`].
    pub async fn websocket_root_client(&self) -> Result<IggyClient, TestBinaryError> {
        self.root_client_for(TransportProtocol::WebSocket).await
    }

    /// The transport of the first configured client, or the primary
    /// transport of the builder when no client is configured.
    ///
    /// # Errors
    ///
    /// [`TestBinaryError::InvalidState`] when neither is set.
    pub fn transport(&self) -> Result<TransportProtocol, TestBinaryError> {
        self.client_configs
            .first()
            .map(|c| c.transport)
            .or(self.primary_transport)
            .ok_or_else(|| TestBinaryError::InvalidState {
                message: "No client transport configured".to_string(),
            })
    }

    /// A new client for [`Self::transport`], logged in as root.
    ///
    /// # Errors
    ///
    /// The errors of [`Self::transport`] and [`Self::root_client_for`].
    pub async fn root_client(&self) -> Result<IggyClient, TestBinaryError> {
        self.root_client_for(self.transport()?).await
    }

    /// `count` new clients for [`Self::transport`], logged in as root.
    ///
    /// # Errors
    ///
    /// The errors of [`Self::transport`] and [`Self::root_clients_for`].
    pub async fn root_clients(&self, count: usize) -> Result<Vec<IggyClient>, TestBinaryError> {
        self.root_clients_for(self.transport()?, count).await
    }

    /// A new client that does not log in, for the transport of the first
    /// configured client or else of the primary client config.
    ///
    /// # Errors
    ///
    /// [`TestBinaryError::InvalidState`] when neither is set, and the errors
    /// of [`Self::new_client_for`].
    pub async fn new_client(&self) -> Result<IggyClient, TestBinaryError> {
        let transport = self
            .client_configs
            .first()
            .map(|c| c.transport)
            .or_else(|| self.primary_client_config.as_ref().map(|c| c.transport))
            .ok_or_else(|| TestBinaryError::InvalidState {
                message: "No client transport configured".to_string(),
            })?;
        self.new_client_for(transport).await
    }

    /// `count` new clients that do not log in, as [`Self::new_client`] makes
    /// them.
    ///
    /// # Errors
    ///
    /// The errors of [`Self::new_client`], for the first client that fails.
    pub async fn new_clients(&self, count: usize) -> Result<Vec<IggyClient>, TestBinaryError> {
        let mut clients = Vec::with_capacity(count);
        for _ in 0..count {
            clients.push(self.new_client().await?);
        }
        Ok(clients)
    }

    /// A new TCP client that does not log in.
    ///
    /// # Errors
    ///
    /// The errors of [`Self::new_client_for`].
    pub async fn tcp_new_client(&self) -> Result<IggyClient, TestBinaryError> {
        self.new_client_for(TransportProtocol::Tcp).await
    }

    /// `count` new TCP clients logged in as root.
    ///
    /// # Errors
    ///
    /// The errors of [`Self::root_client_for`], for the first client that
    /// fails.
    pub async fn tcp_root_clients(&self, count: usize) -> Result<Vec<IggyClient>, TestBinaryError> {
        self.root_clients_for(TransportProtocol::Tcp, count).await
    }

    /// A new HTTP client that does not log in.
    ///
    /// # Errors
    ///
    /// The errors of [`Self::new_client_for`].
    pub async fn http_new_client(&self) -> Result<IggyClient, TestBinaryError> {
        self.new_client_for(TransportProtocol::Http).await
    }

    /// `count` new HTTP clients logged in as root.
    ///
    /// # Errors
    ///
    /// The errors of [`Self::root_client_for`], for the first client that
    /// fails.
    pub async fn http_root_clients(
        &self,
        count: usize,
    ) -> Result<Vec<IggyClient>, TestBinaryError> {
        self.root_clients_for(TransportProtocol::Http, count).await
    }

    /// A new QUIC client that does not log in.
    ///
    /// # Errors
    ///
    /// The errors of [`Self::new_client_for`].
    pub async fn quic_new_client(&self) -> Result<IggyClient, TestBinaryError> {
        self.new_client_for(TransportProtocol::Quic).await
    }

    /// `count` new QUIC clients logged in as root.
    ///
    /// # Errors
    ///
    /// The errors of [`Self::root_client_for`], for the first client that
    /// fails.
    pub async fn quic_root_clients(
        &self,
        count: usize,
    ) -> Result<Vec<IggyClient>, TestBinaryError> {
        self.root_clients_for(TransportProtocol::Quic, count).await
    }

    /// A new WebSocket client that does not log in.
    ///
    /// # Errors
    ///
    /// The errors of [`Self::new_client_for`].
    pub async fn websocket_new_client(&self) -> Result<IggyClient, TestBinaryError> {
        self.new_client_for(TransportProtocol::WebSocket).await
    }

    /// `count` new WebSocket clients logged in as root.
    ///
    /// # Errors
    ///
    /// The errors of [`Self::root_client_for`], for the first client that
    /// fails.
    pub async fn websocket_root_clients(
        &self,
        count: usize,
    ) -> Result<Vec<IggyClient>, TestBinaryError> {
        self.root_clients_for(TransportProtocol::WebSocket, count)
            .await
    }

    pub(super) async fn create_clients(&mut self) -> Result<(), TestBinaryError> {
        let Some(server) = self.servers.first() else {
            return Ok(());
        };

        for config in &self.client_configs {
            let address = match config.transport {
                TransportProtocol::Tcp => server.tcp_addr(),
                TransportProtocol::Http => server.http_addr(),
                TransportProtocol::Quic => server.quic_addr(),
                TransportProtocol::WebSocket => server.websocket_addr(),
            };

            let Some(address) = address else {
                return Err(TestBinaryError::InvalidState {
                    message: format!("{:?} transport not available on server", config.transport),
                });
            };

            let mut config = config.clone();
            if config.tls_enabled
                && let Some(ca_cert_path) = server.tls_ca_cert_path()
            {
                config.tls_ca_file = Some(ca_cert_path);
            }

            let mut client = ClientHandle::new(config, address);
            client.connect().await?;
            self.clients.push(client);
        }

        Ok(())
    }

    fn update_client_addresses(&mut self) {
        let Some(server) = self.servers.first() else {
            return;
        };

        for client in &mut self.clients {
            let address = match client.transport() {
                TransportProtocol::Tcp => server.tcp_addr(),
                TransportProtocol::Http => server.http_addr(),
                TransportProtocol::Quic => server.quic_addr(),
                TransportProtocol::WebSocket => server.websocket_addr(),
            };

            if let Some(addr) = address {
                client.update_address(addr);
            }
        }
    }
}

impl Drop for TestHarness {
    fn drop(&mut self) {
        let _ = block_on(self.stop());
    }
}
