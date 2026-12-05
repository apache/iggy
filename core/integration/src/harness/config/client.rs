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

use bon::Builder;
use iggy::prelude::{
    DEFAULT_ROOT_PASSWORD, DEFAULT_ROOT_USERNAME, TcpClientConfig, TcpClientReconnectionConfig,
};
use iggy_common::TransportProtocol;
use std::net::SocketAddr;
use std::path::PathBuf;

/// The user that a client logs in as right after it connects.
#[derive(Debug, Clone)]
pub struct AutoLoginConfig {
    /// The user name.
    pub username: String,
    /// The password, in plain text.
    pub password: String,
}

impl AutoLoginConfig {
    /// The default root user of the server.
    #[must_use]
    pub fn root() -> Self {
        Self {
            username: DEFAULT_ROOT_USERNAME.to_string(),
            password: DEFAULT_ROOT_PASSWORD.to_string(),
        }
    }

    /// Login as `username` with `password`.
    pub fn new(username: impl Into<String>, password: impl Into<String>) -> Self {
        Self {
            username: username.into(),
            password: password.into(),
        }
    }
}

/// A client that the harness connects to a server at start. The TLS fields
/// apply to TCP and WebSocket only.
#[derive(Debug, Clone, Builder)]
pub struct ClientConfig {
    /// The transport. Default TCP.
    #[builder(default)]
    pub transport: TransportProtocol,
    /// Sets `TCP_NODELAY` on a TCP client. Default `false`.
    #[builder(default)]
    pub tcp_nodelay: bool,
    /// Whether the client connects over TLS. Default `false`.
    #[builder(default)]
    pub ipc: bool,
    #[builder(into)]
    pub ipc_name: Option<String>,
    #[builder(default)]
    pub reconnection_disabled: bool,
    #[builder(default)]
    pub tls_enabled: bool,
    /// The server name that the client expects in the certificate. Empty when
    /// `None`.
    #[builder(into)]
    pub tls_domain: Option<String>,
    /// The CA certificate that the client trusts. The harness sets it to the
    /// CA of the server when it generated one.
    #[builder(into)]
    pub tls_ca_file: Option<PathBuf>,
    /// Whether the client validates the server certificate. Default `false`.
    #[builder(default)]
    pub tls_validate_certificate: bool,
    /// The user to log in as after connect, none when `None`.
    pub auto_login: Option<AutoLoginConfig>,
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self::builder().build()
    }
}

impl ClientConfig {
    /// A TCP client that does not log in.
    #[must_use]
    pub fn tcp() -> Self {
        Self::default()
    }

    /// Creates TCP client that auto-logins as root after connect.
    #[must_use]
    pub fn root_tcp() -> Self {
        Self::builder().auto_login(AutoLoginConfig::root()).build()
    }

    /// A QUIC client that does not log in.
    #[must_use]
    pub fn quic() -> Self {
        Self::builder().transport(TransportProtocol::Quic).build()
    }

    /// Creates QUIC client that auto-logins as root after connect.
    #[must_use]
    pub fn root_quic() -> Self {
        Self::builder()
            .transport(TransportProtocol::Quic)
            .auto_login(AutoLoginConfig::root())
            .build()
    }

    /// An HTTP client that does not log in.
    #[must_use]
    pub fn http() -> Self {
        Self::builder().transport(TransportProtocol::Http).build()
    }

    /// Creates HTTP client that auto-logins as root after connect.
    #[must_use]
    pub fn root_http() -> Self {
        Self::builder()
            .transport(TransportProtocol::Http)
            .auto_login(AutoLoginConfig::root())
            .build()
    }

    /// A WebSocket client that does not log in.
    #[must_use]
    pub fn websocket() -> Self {
        Self::builder()
            .transport(TransportProtocol::WebSocket)
            .build()
    }

    /// Creates WebSocket client that auto-logins as root after connect.
    #[must_use]
    pub fn root_websocket() -> Self {
        Self::builder()
            .transport(TransportProtocol::WebSocket)
            .auto_login(AutoLoginConfig::root())
            .build()
    }

    /// Sets `TCP_NODELAY` on a TCP client.
    #[must_use]
    pub const fn with_nodelay(mut self) -> Self {
        self.tcp_nodelay = true;
        self
    }

    /// Lets the TCP client move its connection to the shared memory link.
    /// Each move sets the umask of the whole test process for a moment, so a
    /// test that uses it must be serial and build its harness first.
    pub fn with_ipc(mut self) -> Self {
        self.ipc = true;
        self
    }

    /// Must equal `ipc.name` of the server. Without it, the TCP port names
    /// the link.
    pub fn with_ipc_name(mut self, ipc_name: impl Into<String>) -> Self {
        self.ipc_name = Some(ipc_name.into());
        self
    }

    /// The TCP client dials no lost connection again. It still dials TCP
    /// once when a shared memory link closes.
    pub fn with_reconnection_disabled(mut self) -> Self {
        self.reconnection_disabled = true;
        self
    }

    /// Connects over TLS to the server name `domain`. `ca_file` is the CA to
    /// trust, and `validate` turns on the check of the server certificate.
    #[must_use]
    pub fn with_tls(
        mut self,
        domain: impl Into<String>,
        ca_file: Option<PathBuf>,
        validate: bool,
    ) -> Self {
        self.tls_enabled = true;
        self.tls_domain = Some(domain.into());
        self.tls_ca_file = ca_file;
        self.tls_validate_certificate = validate;
        self
    }

    /// Add auto-login to any client config.
    #[must_use]
    pub fn with_auto_login(
        mut self,
        username: impl Into<String>,
        password: impl Into<String>,
    ) -> Self {
        self.auto_login = Some(AutoLoginConfig::new(username, password));
        self
    }

    /// Add root auto-login to any client config.
    #[must_use]
    pub fn with_root_login(mut self) -> Self {
        self.auto_login = Some(AutoLoginConfig::root());
        self
    }

    pub(crate) fn tcp_client_config(&self, server_address: SocketAddr) -> TcpClientConfig {
        TcpClientConfig {
            server_address: server_address.to_string(),
            nodelay: self.tcp_nodelay,
            ipc: self.ipc,
            ipc_name: self.ipc_name.clone().unwrap_or_default(),
            tls_enabled: self.tls_enabled,
            tls_domain: self.tls_domain.clone().unwrap_or_default(),
            tls_ca_file: self
                .tls_ca_file
                .as_ref()
                .map(|path| path.display().to_string()),
            tls_validate_certificate: self.tls_validate_certificate,
            reconnection: TcpClientReconnectionConfig {
                enabled: !self.reconnection_disabled,
                ..TcpClientReconnectionConfig::default()
            },
            ..TcpClientConfig::default()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::Ipv4Addr;

    #[test]
    fn test_client_config() {
        let tcp = ClientConfig::tcp().with_nodelay();
        assert_eq!(tcp.transport, TransportProtocol::Tcp);
        assert!(tcp.tcp_nodelay);

        let quic = ClientConfig::quic();
        assert_eq!(quic.transport, TransportProtocol::Quic);

        let tls = ClientConfig::tcp().with_tls("localhost", None, false);
        assert!(tls.tls_enabled);
        assert_eq!(tls.tls_domain, Some("localhost".to_string()));
    }

    #[test]
    fn test_with_ipc() {
        let address = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
        let tcp = ClientConfig::tcp().tcp_client_config(address);
        assert_eq!(tcp.server_address, address.to_string());
        assert!(!tcp.ipc);
        assert_eq!(tcp.ipc_name, "");
        assert!(tcp.reconnection.enabled);

        let ipc = ClientConfig::tcp()
            .with_ipc()
            .with_ipc_name("node-1")
            .tcp_client_config(address);
        assert!(ipc.ipc);
        assert_eq!(ipc.ipc_name, "node-1");

        let once = ClientConfig::tcp()
            .with_reconnection_disabled()
            .tcp_client_config(address);
        assert!(!once.reconnection.enabled);
    }

    #[test]
    fn test_root_tcp_config() {
        let root_tcp = ClientConfig::root_tcp();
        assert_eq!(root_tcp.transport, TransportProtocol::Tcp);
        assert!(root_tcp.auto_login.is_some());
        let login = root_tcp.auto_login.unwrap();
        assert_eq!(login.username, DEFAULT_ROOT_USERNAME);
        assert_eq!(login.password, DEFAULT_ROOT_PASSWORD);
    }

    #[test]
    fn test_with_auto_login() {
        let config = ClientConfig::tcp().with_auto_login("user", "pass");
        assert!(config.auto_login.is_some());
        let login = config.auto_login.unwrap();
        assert_eq!(login.username, "user");
        assert_eq!(login.password, "pass");
    }

    #[test]
    fn test_with_root_login() {
        let config = ClientConfig::quic().with_root_login();
        assert_eq!(config.transport, TransportProtocol::Quic);
        assert!(config.auto_login.is_some());
        let login = config.auto_login.unwrap();
        assert_eq!(login.username, DEFAULT_ROOT_USERNAME);
    }
}
