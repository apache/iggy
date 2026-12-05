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
pub struct TcpClientConfig {
    /// The address of the Iggy server.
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
    /// host to the shared memory link. For the requirements and the effect on
    /// the umask of the process, see [`crate::TcpClientConfigBuilder::with_ipc`].
    pub ipc: bool,
    /// Replaces the TCP port in the name of the shared memory link. It must
    /// equal `ipc.name` of the server and pass [`is_valid_ipc_name`].
    /// If empty, the name uses the TCP port that the client dials.
    pub ipc_name: String,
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
            ipc: false,
            ipc_name: String::new(),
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
            ipc: connection_string.options().ipc(),
            ipc_name: connection_string.options().ipc_name().into(),
        }
    }
}

// The server configuration checks its `ipc.name` with this limit and its own
// character loop, so that its errors name the bad character. `InstanceName`
// in `iggy_ipc` repeats the character rule, because this crate is not one of
// its dependencies. A change of the rule changes all three places.
/// The longest `ipc_name`, in bytes.
pub const MAX_IPC_NAME_LEN: usize = 64;

/// Whether `ipc_name` can name the shared memory link of a server: at most
/// [`MAX_IPC_NAME_LEN`] bytes of ASCII letters, digits, `-` and `_`. Empty
/// passes, and names the link by the TCP port. A configuration front end
/// checks it early, so that its error names its own setting.
#[must_use]
pub fn is_valid_ipc_name(ipc_name: &str) -> bool {
    ipc_name.len() <= MAX_IPC_NAME_LEN
        && ipc_name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}
