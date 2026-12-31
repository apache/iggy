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

use crate::types::configuration::auth_config::connection_string::ConnectionString;
use crate::types::configuration::auth_config::connection_string_options::ConnectionStringOptions;
use crate::types::configuration::tcp_config::tcp_connection_string_options::TcpConnectionStringOptions;
use crate::{AutoLogin, NonZeroIggyDuration, PendingOperationsConfig, TcpClientReconnectionConfig};
use std::str::FromStr;

/// Configuration for the TCP client.
#[derive(Debug, Clone)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "a public struct of a published crate, each bool is one independent option of \
              the TCP client"
)]
pub struct TcpClientConfig {
    /// The address of the Iggy server, or the addresses of several nodes of one cluster separated by
    /// commas. The client signs in on the first node that answers. While another node follows, it
    /// waits at most 5 s for a sign-in that a node accepted the connection for.
    pub server_address: String,
    /// Whether to use TLS when connecting to the server.
    pub tls_enabled: bool,
    /// The domain to use for TLS when connecting to the server.
    /// If empty, automatically extracts the hostname/IP from `server_address`.
    pub tls_domain: String,
    /// The path to the CA file for TLS.
    pub tls_ca_file: Option<String>,
    /// Whether to validate the TLS certificate.
    pub tls_validate_certificate: bool,
    /// Whether to automatically login user after establishing connection.
    pub auto_login: AutoLogin,
    /// Shared limits across this client's mutation lanes.
    pub pending_operations: PendingOperationsConfig,
    /// Whether to automatically reconnect when disconnected.
    pub reconnection: TcpClientReconnectionConfig,
    /// Interval of heartbeats sent by the client
    pub heartbeat_interval: NonZeroIggyDuration,
    /// Disable Nagle algorithm for the TCP socket.
    pub nodelay: bool,
    /// Whether the client tries to move each connection to a server on the same
    /// host to the shared memory link. For the requirements, see
    /// [`crate::TcpClientConfigBuilder::with_ipc_enabled`].
    pub ipc_enabled: bool,
    /// The rack, or zone, of this client. With a rack, the fetches that store
    /// no offset and read no stored one go to an in-sync replica in that rack,
    /// and the sends without a key go to the partitions whose primary is in
    /// it. `poll_messages` and the reads of a consumer group stay on the
    /// primary. `None` reads and sends through the primaries.
    pub client_rack: Option<String>,
}

impl Default for TcpClientConfig {
    #[expect(clippy::unwrap_used, reason = "\"5s\" parses to a non-zero duration")]
    fn default() -> Self {
        Self {
            server_address: "127.0.0.1:8090".to_string(),
            tls_enabled: false,
            tls_domain: String::new(),
            tls_ca_file: None,
            tls_validate_certificate: true,
            heartbeat_interval: NonZeroIggyDuration::from_str("5s").unwrap(),
            auto_login: AutoLogin::Disabled,
            pending_operations: PendingOperationsConfig::default(),
            reconnection: TcpClientReconnectionConfig::default(),
            nodelay: false,
            ipc_enabled: false,
            client_rack: None,
        }
    }
}

impl From<ConnectionString<TcpConnectionStringOptions>> for TcpClientConfig {
    fn from(connection_string: ConnectionString<TcpConnectionStringOptions>) -> Self {
        Self {
            server_address: connection_string.server_address().into(),
            auto_login: connection_string.auto_login().to_owned(),
            pending_operations: connection_string.options().pending_operations(),
            tls_enabled: connection_string.options().tls_enabled(),
            tls_domain: connection_string.options().tls_domain().into(),
            tls_ca_file: connection_string.options().tls_ca_file().to_owned(),
            tls_validate_certificate: connection_string.options().tls_validate_certificate(),
            reconnection: connection_string.options().reconnection().to_owned(),
            heartbeat_interval: connection_string.options().heartbeat_interval(),
            nodelay: connection_string.options().nodelay(),
            ipc_enabled: connection_string.options().ipc_enabled(),
            client_rack: connection_string.options().client_rack().map(str::to_owned),
        }
    }
}
