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

use crate::types::configuration::tcp_config::tcp_client_config::is_valid_ipc_name;
use crate::{
    AutoLogin, IggyDuration, IggyError, NonZeroIggyDuration, PendingOperationsConfig,
    TcpClientConfig, validate_server_address,
};

/// Builder for the TCP client configuration.
/// Allows configuring the TCP client with custom settings or using defaults:
/// - `server_address`: Default is "127.0.0.1:8090"
/// - `auto_login`: Default is `AutoLogin::Disabled`.
/// - `reconnection`: Default is enabled unlimited retries and 1 second interval.
/// - `tls_enabled`: Default is false.
/// - `tls_domain`: Default is "" (auto-detected from `server_address`).
/// - `tls_ca_file`: Default is None.
/// - `ipc`: Default is false.
/// - `ipc_name`: Default is "" (the link name uses the TCP port that the client dials).
#[derive(Debug, Default)]
pub struct TcpClientConfigBuilder {
    config: TcpClientConfig,
}

impl TcpClientConfigBuilder {
    /// A builder that starts from the defaults of `TcpClientConfig`.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the server address for the TCP client.
    #[must_use]
    pub fn with_server_address(mut self, server_address: String) -> Self {
        self.config.server_address = server_address;
        self
    }

    /// Sets client-wide active and retained mutation limits.
    #[must_use]
    pub const fn with_pending_operations(
        mut self,
        pending_operations: PendingOperationsConfig,
    ) -> Self {
        self.config.pending_operations = pending_operations;
        self
    }

    /// Sets the auto sign in during connection.
    #[must_use]
    pub fn with_auto_sign_in(mut self, auto_sign_in: AutoLogin) -> Self {
        self.config.auto_login = auto_sign_in;
        self
    }

    /// Turns reconnection on. It is on by default.
    #[must_use]
    pub const fn with_enabled_reconnection(mut self) -> Self {
        self.config.reconnection.enabled = true;
        self
    }

    /// Sets the number of retries when connecting to the server.
    #[must_use]
    pub const fn with_reconnection_max_retries(mut self, max_retries: Option<u32>) -> Self {
        self.config.reconnection.max_retries = max_retries;
        self
    }

    /// Sets the full-jitter exponential backoff base, capped at 10 seconds.
    #[must_use]
    pub const fn with_reconnection_interval(mut self, interval: NonZeroIggyDuration) -> Self {
        self.config.reconnection.interval = interval;
        self
    }

    /// Sets the stable connection duration that resets the retry count and backoff.
    #[must_use]
    pub const fn with_reestablish_after(mut self, reestablish_after: IggyDuration) -> Self {
        self.config.reconnection.reestablish_after = reestablish_after;
        self
    }

    /// Sets whether to use TLS when connecting to the server.
    #[must_use]
    pub const fn with_tls_enabled(mut self, tls_enabled: bool) -> Self {
        self.config.tls_enabled = tls_enabled;
        self
    }

    /// Sets the domain to use for TLS when connecting to the server.
    /// If not set or empty, the hostname/IP will be automatically extracted from `server_address`.
    #[must_use]
    pub fn with_tls_domain(mut self, tls_domain: String) -> Self {
        self.config.tls_domain = tls_domain;
        self
    }

    /// Sets the path to the CA file for TLS.
    #[must_use]
    pub fn with_tls_ca_file(mut self, tls_ca_file: String) -> Self {
        self.config.tls_ca_file = Some(tls_ca_file);
        self
    }

    /// Sets whether to validate the TLS certificate.
    #[must_use]
    pub const fn with_tls_validate_certificate(mut self, tls_validate_certificate: bool) -> Self {
        self.config.tls_validate_certificate = tls_validate_certificate;
        self
    }

    /// Sets the nodelay option for the TCP socket.
    #[must_use]
    pub const fn with_no_delay(mut self) -> Self {
        self.config.nodelay = true;
        self
    }

    /// Sets whether the client tries to move each connection to a server on the same
    /// host to the shared memory link. The client connects and signs in over TCP
    /// first, and a connection that cannot use the link stays on TCP.
    ///
    /// Needs the cargo feature `ipc` of the `iggy` crate, on Linux. Otherwise the
    /// client logs one warning and uses TCP.
    ///
    /// Each attempt to move a connection to the link sets the umask of the whole
    /// process to `0177` for the time of one socket bind. In that moment a
    /// directory that another thread creates gets mode `0600` at most (no search
    /// bit), a file or socket that it creates loses its group and other permission
    /// bits, and a child process that it starts keeps the umask `0177` for its
    /// whole life. See <https://github.com/eclipse-iceoryx/iceoryx2/issues/2040>.
    pub fn with_ipc(mut self, ipc: bool) -> Self {
        self.config.ipc = ipc;
        self
    }

    /// Sets the name that replaces the TCP port in the name of the shared memory link.
    /// It must equal `ipc.name` of the server.
    /// If not set or empty, the name uses the TCP port that the client dials.
    /// Set it when the server sets `ipc.name`. If the client dials a port that differs
    /// from the port on which the server listens, set the same name on both sides.
    /// If [`is_valid_ipc_name`] rejects the name, [`Self::build`] returns
    /// [`IggyError::InvalidConfiguration`].
    pub fn with_ipc_name(mut self, ipc_name: String) -> Self {
        self.config.ipc_name = ipc_name;
        self
    }

    /// Builds the TCP client configuration, with the server address trimmed.
    ///
    /// # Errors
    ///
    /// `IggyError::InvalidIpAddress` when the trimmed server address is not
    /// `host:port` or `[ipv6]:port` with a valid port.
    pub fn build(mut self) -> Result<TcpClientConfig, IggyError> {
        self.config.server_address = self.config.server_address.trim().to_owned();
        validate_server_address(&self.config.server_address)?;
        if !is_valid_ipc_name(&self.config.ipc_name) {
            return Err(IggyError::InvalidConfiguration);
        }

        Ok(self.config)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::IggyError;

    fn builder_with_address(addr: &str) -> TcpClientConfigBuilder {
        let mut builder = TcpClientConfigBuilder::default();
        builder.config.server_address = addr.to_string();
        builder
    }

    #[test]
    fn valid_ipv4_should_succeed() {
        let builder = builder_with_address("127.0.0.1:8080");
        assert!(builder.build().is_ok());
    }

    #[test]
    fn valid_ipv6_with_brackets_should_succeed() {
        let builder = builder_with_address("[::1]:8080");
        assert!(builder.build().is_ok());
    }

    #[test]
    fn valid_ipv6_without_brackets_should_fail() {
        let builder = builder_with_address("::1:8080");
        assert!(matches!(
            builder.build(),
            Err(IggyError::InvalidIpAddress(_, _))
        ));
    }

    #[test]
    fn valid_dns_name_should_succeed() {
        let builder = builder_with_address("localhost:8080");
        assert!(builder.build().is_ok());
    }

    #[test]
    fn unresolvable_hostname_should_succeed() {
        // Format is valid; DNS resolution is not attempted
        let builder = builder_with_address("invalid.ip:8080");
        assert!(builder.build().is_ok());
    }

    #[test]
    fn invalid_port_should_fail() {
        let builder = builder_with_address("127.0.0.1:invalid");
        assert!(matches!(
            builder.build(),
            Err(IggyError::InvalidIpAddress(_, _))
        ));
    }

    #[test]
    fn ipv6_missing_closing_bracket_should_fail() {
        let builder = builder_with_address("[::1:8080");
        assert!(matches!(
            builder.build(),
            Err(IggyError::InvalidIpAddress(_, _))
        ));
    }

    #[test]
    fn missing_port_should_fail() {
        let builder = builder_with_address("127.0.0.1");
        assert!(matches!(
            builder.build(),
            Err(IggyError::InvalidIpAddress(_, _))
        ));
    }

    #[test]
    fn docker_compose_service_name_should_succeed() {
        let builder = builder_with_address("iggy-server:8090");
        assert!(builder.build().is_ok());
    }

    #[test]
    fn untouched_ipc_settings_should_stay_off_and_unnamed() {
        let config = TcpClientConfigBuilder::new().build().unwrap();
        assert!(!config.ipc);
        assert_eq!(config.ipc_name, "");
    }

    #[test]
    fn ipc_with_valid_name_should_succeed() {
        let longest_name = "a".repeat(64);
        for name in ["", "replica_1-A", longest_name.as_str()] {
            let config = TcpClientConfigBuilder::new()
                .with_ipc(true)
                .with_ipc_name(name.to_owned())
                .build()
                .unwrap();
            assert!(config.ipc, "{name}");
            assert_eq!(config.ipc_name, name);
        }
        let config = TcpClientConfigBuilder::new()
            .with_ipc(true)
            .with_ipc(false)
            .build()
            .unwrap();
        assert!(!config.ipc);
    }

    #[test]
    fn invalid_ipc_name_should_fail() {
        let too_long_name = "a".repeat(65);
        for name in ["a b", "a/b", "a.b", " ", "\u{17c}", too_long_name.as_str()] {
            // The name is checked also while the link is off, as on the server.
            for ipc in [true, false] {
                let builder = TcpClientConfigBuilder::new()
                    .with_ipc(ipc)
                    .with_ipc_name(name.to_owned());
                assert!(
                    matches!(builder.build(), Err(IggyError::InvalidConfiguration)),
                    "{name}"
                );
            }
        }
    }
}
