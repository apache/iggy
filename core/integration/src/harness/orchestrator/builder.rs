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

use super::harness::TestHarness;
use crate::harness::config::{
    ClientConfig, ConnectorsRuntimeConfig, IpAddrKind, JwksConfig, McpConfig, TestServerConfig,
};

use crate::harness::context::TestContext;
use crate::harness::error::TestBinaryError;
use crate::harness::handle::ServerHandle;
use crate::harness::peer_relay::{PeerFrameFilter, PeerRelays};
use crate::harness::port_reserver::ClusterPortReserver;
use crate::harness::traits::TestBinary;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use uuid::Uuid;

const VIEW_PROBE_INTERVAL_ENV: &str = "IGGY_CLUSTER_REQUEST_START_VIEW_RETRANSMIT_INTERVAL";

/// Builder for `TestHarness` with fluent configuration API.
pub struct TestHarnessBuilder {
    test_name: Option<String>,
    server_config: Option<TestServerConfig>,
    mcp_config: Option<McpConfig>,
    connectors_runtime_config: Option<ConnectorsRuntimeConfig>,
    jwks_config: Option<JwksConfig>,
    primary_transport: Option<iggy_common::TransportProtocol>,
    primary_client_config: Option<ClientConfig>,
    clients: Vec<ClientConfig>,
    cleanup: bool,
    cluster_node_count: Option<usize>,
    peer_relays: bool,
    peer_frame_filter: Option<PeerFrameFilter>,
}

impl Default for TestHarnessBuilder {
    fn default() -> Self {
        Self {
            test_name: None,
            server_config: None,
            mcp_config: None,
            jwks_config: None,
            connectors_runtime_config: None,
            primary_transport: None,
            primary_client_config: None,
            clients: Vec::new(),
            cleanup: true,
            cluster_node_count: None,
            peer_relays: false,
            peer_frame_filter: None,
        }
    }
}

impl TestHarnessBuilder {
    /// Override the test name (defaults to thread name or UUID).
    #[must_use]
    pub fn test_name(mut self, name: impl Into<String>) -> Self {
        self.test_name = Some(name.into());
        self
    }

    /// Configure the iggy-server.
    #[must_use]
    pub fn server(mut self, config: TestServerConfig) -> Self {
        self.server_config = Some(config);
        self
    }

    /// Configure the iggy-server with default settings.
    #[must_use]
    pub fn default_server(mut self) -> Self {
        self.server_config = Some(TestServerConfig::default());
        self
    }

    /// Configure the MCP server.
    #[must_use]
    pub fn mcp(mut self, config: McpConfig) -> Self {
        self.mcp_config = Some(config);
        self
    }

    /// Configure the MCP server with default settings.
    #[must_use]
    pub fn default_mcp(mut self) -> Self {
        self.mcp_config = Some(McpConfig::default());
        self
    }

    /// Configure the connectors runtime.
    #[must_use]
    pub fn connectors_runtime(mut self, config: ConnectorsRuntimeConfig) -> Self {
        self.connectors_runtime_config = Some(config);
        self
    }

    /// Configure the JWKS server.
    #[must_use]
    pub fn jwks(mut self, config: JwksConfig) -> Self {
        self.jwks_config = Some(config);
        self
    }

    /// Add a TCP client.
    #[must_use]
    pub fn tcp_client(mut self) -> Self {
        self.clients.push(ClientConfig::tcp());
        self
    }

    /// Add a TCP client with `TCP_NODELAY`.
    #[must_use]
    pub fn tcp_client_nodelay(mut self) -> Self {
        self.clients.push(ClientConfig::tcp().with_nodelay());
        self
    }

    /// Add a TCP client that auto-logins as root.
    #[must_use]
    pub fn root_tcp_client(mut self) -> Self {
        self.clients.push(ClientConfig::root_tcp());
        self
    }

    /// Add a TCP client with `TCP_NODELAY` that auto-logins as root.
    #[must_use]
    pub fn root_tcp_client_nodelay(mut self) -> Self {
        self.clients.push(ClientConfig::root_tcp().with_nodelay());
        self
    }

    /// Add a QUIC client.
    #[must_use]
    pub fn quic_client(mut self) -> Self {
        self.clients.push(ClientConfig::quic());
        self
    }

    /// Add a QUIC client that auto-logins as root.
    #[must_use]
    pub fn root_quic_client(mut self) -> Self {
        self.clients.push(ClientConfig::root_quic());
        self
    }

    /// Add an HTTP client.
    #[must_use]
    pub fn http_client(mut self) -> Self {
        self.clients.push(ClientConfig::http());
        self
    }

    /// Add an HTTP client that auto-logins as root.
    #[must_use]
    pub fn root_http_client(mut self) -> Self {
        self.clients.push(ClientConfig::root_http());
        self
    }

    /// Add a WebSocket client.
    #[must_use]
    pub fn websocket_client(mut self) -> Self {
        self.clients.push(ClientConfig::websocket());
        self
    }

    /// Add a WebSocket client that auto-logins as root.
    #[must_use]
    pub fn root_websocket_client(mut self) -> Self {
        self.clients.push(ClientConfig::root_websocket());
        self
    }

    /// Add a custom client configuration.
    #[must_use]
    pub fn client(mut self, config: ClientConfig) -> Self {
        self.clients.push(config);
        self
    }

    /// Set the primary transport and client config without auto-connecting.
    /// Used by the macro when the test doesn't use `client: &IggyClient` parameter
    /// but still needs transport info for `new_client()` etc.
    #[must_use]
    pub fn primary_client(mut self, config: ClientConfig) -> Self {
        self.primary_transport = Some(config.transport);
        self.primary_client_config = Some(config);
        self
    }

    /// Set whether to cleanup test data on successful completion.
    #[must_use]
    pub const fn cleanup(mut self, cleanup: bool) -> Self {
        self.cleanup = cleanup;
        self
    }

    /// Configure a multi-node cluster.
    ///
    /// When set, creates N server nodes configured as a cluster.
    /// The first node starts as leader candidate, others as followers.
    #[must_use]
    pub const fn cluster_nodes(mut self, count: usize) -> Self {
        self.cluster_node_count = Some(count);
        self
    }

    /// Route every replica-to-replica link through a TCP relay the harness
    /// owns, so a test can cut a node off from its peers with
    /// [`TestHarness::isolate_node`] and restore it with
    /// [`TestHarness::heal_node`]. Cluster-only: `build` fails for a single
    /// node. Client ports are not relayed.
    #[must_use]
    pub const fn peer_relays(mut self) -> Self {
        self.peer_relays = true;
        self
    }

    /// Turn on [`Self::peer_relays`], so `build` fails for a single node, and
    /// forward only the replica frames for which `filter` returns `true`.
    ///
    /// `filter` gets each whole frame, header first. A dropped frame is not
    /// counted in [`PeerTraffic`](crate::harness::PeerTraffic).
    #[must_use]
    pub fn filter_peer_frames(
        mut self,
        filter: impl Fn(&[u8]) -> bool + Send + Sync + 'static,
    ) -> Self {
        self.peer_relays = true;
        self.peer_frame_filter = Some(Arc::new(filter));
        self
    }

    /// Build the `TestHarness`. Does NOT start any binaries.
    ///
    /// # Errors
    ///
    /// - [`TestBinaryError::FileSystemError`] when the test directory cannot
    ///   be created.
    /// - [`TestBinaryError::InvalidState`] when peer relays are asked for
    ///   without a cluster, or ephemeral ports with a cluster. Also when the
    ///   cluster ports cannot be reserved: no port band lies clear of the
    ///   kernel's ephemeral range, a slot lock fails, every slot is in use, or
    ///   a node has no replica port to relay.
    /// - [`TestBinaryError::Io`] when a peer relay cannot bind its listener or
    ///   start its thread.
    pub fn build(mut self) -> Result<TestHarness, TestBinaryError> {
        #[cfg(target_os = "linux")]
        crate::harness::handle::umask::capture();
        let mut context = TestContext::new(self.test_name, self.cleanup)?;
        context.ensure_created()?;
        let context = Arc::new(context);

        // A fresh cluster has no primary to answer the first five view probes.
        // Preserve the server timing for explicit topologies and custom configs.
        if let Some(config) = &mut self.server_config
            && self.cluster_node_count.is_none()
            && !self.peer_relays
            && config.executable_path.is_none()
            && !config.extra_envs.contains_key("IGGY_CONFIG_PATH")
            && std::env::var_os("IGGY_TEST_CLUSTER_NODES").is_none()
            && std::env::var_os(VIEW_PROBE_INTERVAL_ENV).is_none()
        {
            config
                .extra_envs
                .entry(VIEW_PROBE_INTERVAL_ENV.to_owned())
                .or_insert_with(|| "200ms".to_owned());
        }

        let (mut servers, peer_relays) = build_servers(
            self.server_config,
            self.cluster_node_count,
            self.peer_relays,
            self.peer_frame_filter.as_ref(),
            &context,
        )?;

        // Attach MCP and connectors runtime to the first server (primary)
        if let Some(server) = servers.first_mut() {
            if let Some(config) = self.mcp_config {
                server.set_mcp_config(config);
            }
            if let Some(config) = self.connectors_runtime_config {
                server.set_connectors_runtime_config(config);
            }
        }

        // Default to TCP transport if server is configured but no client transport specified
        let primary_transport =
            if self.primary_transport.is_none() && !servers.is_empty() && self.clients.is_empty() {
                Some(iggy_common::TransportProtocol::Tcp)
            } else {
                self.primary_transport
            };

        Ok(TestHarness {
            context,
            servers,
            clients: Vec::new(),
            client_configs: self.clients,
            primary_transport,
            primary_client_config: self.primary_client_config,
            jwks_config: self.jwks_config,
            jwks_server: None,
            floci_bucket: None,
            gcs_bucket: None,
            started: false,
            peer_relays,
        })
    }
}

fn build_servers(
    server_config: Option<TestServerConfig>,
    cluster_node_count: Option<usize>,
    peer_relays: bool,
    peer_frame_filter: Option<&PeerFrameFilter>,
    context: &Arc<TestContext>,
) -> Result<(Vec<ServerHandle>, Option<PeerRelays>), TestBinaryError> {
    let Some(config) = server_config else {
        if peer_relays {
            return Err(TestBinaryError::InvalidState {
                message: "peer_relays needs a cluster, but the harness has no server".to_string(),
            });
        }
        return Ok((Vec::new(), None));
    };

    let node_count = cluster_node_count.unwrap_or_else(default_cluster_node_count);

    // A one-voter cluster still needs its roster and replica listener to admit learners.
    let cluster_enabled = config
        .extra_envs
        .get("IGGY_CLUSTER_ENABLED")
        .is_some_and(|value| value == "true");
    if node_count == 1 && !cluster_enabled {
        if peer_relays {
            return Err(TestBinaryError::InvalidState {
                message: "peer_relays needs a cluster, but the harness has a single node"
                    .to_string(),
            });
        }
        return Ok((
            vec![ServerHandle::with_config(config, context.clone())],
            None,
        ));
    }

    // The roster below names every node's ports before any node boots, which
    // is exactly what ephemeral ports cannot do.
    if config.ephemeral_ports {
        return Err(TestBinaryError::InvalidState {
            message: format!(
                "ephemeral_ports needs a single node, but the harness has {node_count} nodes"
            ),
        });
    }

    // Cluster: pre-reserve all ports
    let cluster_ports = ClusterPortReserver::reserve(node_count, config.ip_kind, &config)?;
    let all_addrs = cluster_ports.all_addresses();
    let cluster_name = format!("test-cluster-{}", Uuid::new_v4());
    let relays = if peer_relays {
        let replica_addrs = all_addrs
            .iter()
            .enumerate()
            .map(|(node, addrs)| {
                addrs
                    .tcp_replica
                    .ok_or_else(|| TestBinaryError::InvalidState {
                        message: format!("node {node} has no replica port to relay"),
                    })
            })
            .collect::<Result<Vec<SocketAddr>, _>>()?;
        Some(PeerRelays::bind(
            config.ip_kind.loopback(),
            &replica_addrs,
            peer_frame_filter,
        )?)
    } else {
        None
    };

    let mut servers = Vec::with_capacity(node_count);
    for (i, (addrs, reserver)) in all_addrs
        .iter()
        .zip(cluster_ports.into_reservers())
        .enumerate()
    {
        let mut cluster_envs = build_cluster_envs(
            i,
            &cluster_name,
            &all_addrs,
            config.ip_kind,
            relays.as_ref(),
        );

        // Inject the pre-reserved port addresses
        if let Some(tcp) = addrs.tcp {
            cluster_envs.insert("IGGY_TCP_ADDRESS".to_string(), tcp.to_string());
        }
        if let Some(http) = addrs.http {
            cluster_envs.insert("IGGY_HTTP_ADDRESS".to_string(), http.to_string());
        }
        if let Some(quic) = addrs.quic {
            cluster_envs.insert("IGGY_QUIC_ADDRESS".to_string(), quic.to_string());
        }
        if let Some(websocket) = addrs.websocket {
            cluster_envs.insert("IGGY_WEBSOCKET_ADDRESS".to_string(), websocket.to_string());
        }

        #[expect(
            clippy::cast_possible_truncation,
            reason = "`ClusterPortReserver::reserve` above locked one port slot per node, and the band has at most `u16::MAX` slots, so the node index fits in `u32`"
        )]
        let mut server = ServerHandle::with_cluster_config(
            config.clone(),
            context.clone(),
            i as u32,
            cluster_envs,
        );
        server.set_port_reserver(reserver);
        servers.push(server);
    }

    Ok((servers, relays))
}

fn default_cluster_node_count() -> usize {
    // Suite-wide override: run every test that does not pin `cluster_nodes`
    // against an N-node cluster (e.g. `IGGY_TEST_CLUSTER_NODES=1` probes the
    // whole vsr suite on a single the server node). Explicit attrs win.
    if let Some(count) = std::env::var("IGGY_TEST_CLUSTER_NODES")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|count| *count >= 1)
    {
        return count;
    }

    3
}

fn build_cluster_envs(
    node_index: usize,
    cluster_name: &str,
    all_addrs: &[crate::harness::port_reserver::ProtocolAddresses],
    ip_kind: IpAddrKind,
    peer_relays: Option<&PeerRelays>,
) -> HashMap<String, String> {
    let mut envs = HashMap::new();

    let loopback = ip_kind.loopback();

    envs.insert("IGGY_CLUSTER_ENABLED".to_string(), "true".to_string());
    envs.insert("IGGY_CLUSTER_NAME".to_string(), cluster_name.to_string());
    envs.insert(
        "IGGY_MESSAGE_BUS_RECONNECT_PERIOD".to_string(),
        "100ms".to_string(),
    );

    // Emit the full roster at cluster.nodes[*]. Node identity comes from the
    // per-node --replica-id CLI flag, which picks which entry is self. With
    // peer relays, a peer's replica port is the relay this node dials it
    // through, so the roster differs per node; the node's own entry keeps the
    // port it binds.
    for (i, addrs) in all_addrs.iter().enumerate() {
        envs.insert(format!("IGGY_CLUSTER_NODES_{i}_NAME"), format!("node-{i}"));
        envs.insert(format!("IGGY_CLUSTER_NODES_{i}_IP"), loopback.to_string());
        envs.insert(format!("IGGY_CLUSTER_NODES_{i}_REPLICA_ID"), i.to_string());

        if let Some(tcp) = addrs.tcp {
            envs.insert(
                format!("IGGY_CLUSTER_NODES_{i}_PORTS_TCP"),
                tcp.port().to_string(),
            );
        }
        let relayed = peer_relays
            .filter(|_| i != node_index)
            .and_then(|relays| relays.address(node_index, i));
        if let Some(tcp_replica) = relayed.or(addrs.tcp_replica) {
            envs.insert(
                format!("IGGY_CLUSTER_NODES_{i}_PORTS_TCP_REPLICA"),
                tcp_replica.port().to_string(),
            );
        }
        if let Some(http) = addrs.http {
            envs.insert(
                format!("IGGY_CLUSTER_NODES_{i}_PORTS_HTTP"),
                http.port().to_string(),
            );
        }
        if let Some(quic) = addrs.quic {
            envs.insert(
                format!("IGGY_CLUSTER_NODES_{i}_PORTS_QUIC"),
                quic.port().to_string(),
            );
        }
        if let Some(websocket) = addrs.websocket {
            envs.insert(
                format!("IGGY_CLUSTER_NODES_{i}_PORTS_WEBSOCKET"),
                websocket.port().to_string(),
            );
        }
    }

    envs
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    #[test]
    fn test_builder_with_server() {
        let harness = TestHarness::builder()
            .server(
                TestServerConfig::builder()
                    .extra_envs(HashMap::from([(
                        "IGGY_PARTITION_VALIDATE_CHECKSUM".to_string(),
                        "false".to_string(),
                    )]))
                    .build(),
            )
            .tcp_client()
            .build()
            .unwrap();

        assert_eq!(harness.servers.len(), default_cluster_node_count());
        assert!(!harness.started);
        assert_eq!(harness.client_configs.len(), 1);
    }

    #[test]
    fn test_builder_with_mcp() {
        let harness = TestHarness::builder()
            .default_server()
            .default_mcp()
            .tcp_client()
            .build()
            .unwrap();

        assert_eq!(harness.servers.len(), default_cluster_node_count());
        assert!(harness.mcp().is_some());
    }

    #[test]
    fn test_builder_multiple_clients() {
        let harness = TestHarness::builder()
            .default_server()
            .tcp_client()
            .http_client()
            .quic_client()
            .build()
            .unwrap();

        assert_eq!(harness.client_configs.len(), 3);
    }

    #[test]
    fn test_builder_root_tcp_client() {
        let harness = TestHarness::builder()
            .default_server()
            .root_tcp_client()
            .build()
            .unwrap();

        assert_eq!(harness.client_configs.len(), 1);
        assert!(harness.client_configs[0].auto_login.is_some());
    }

    #[test]
    fn test_builder_with_custom_config() {
        let harness = TestHarness::builder()
            .server(
                TestServerConfig::builder()
                    .quic_enabled(false)
                    .websocket_enabled(false)
                    .extra_envs(HashMap::from([
                        (
                            "IGGY_PARTITION_VALIDATE_CHECKSUM".to_string(),
                            "false".to_string(),
                        ),
                        ("TEST".to_string(), "value".to_string()),
                    ]))
                    .build(),
            )
            .build()
            .unwrap();

        assert_eq!(harness.servers.len(), default_cluster_node_count());
    }
}
