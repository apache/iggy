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

use crate::{
    AutoLogin, IggyDuration, IggyError, NonZeroIggyDuration, PendingOperationsConfig,
    WebSocketClientConfig, validate_client_rack, validate_server_addresses,
};

/// Builder for the WebSocket client configuration.
/// Allows configuring the WebSocket client with custom settings or using defaults:
/// - `server_address`: Default is "127.0.0.1:8092"
/// - `auto_login`: Default is `AutoLogin::Disabled`.
/// - `reconnection`: Default is enabled unlimited retries and 1 second interval.
/// - `heartbeat_interval`: Default is 5 seconds.
/// - WebSocket-specific options with sensible defaults from tungstenite.
#[derive(Debug, Default)]
pub struct WebSocketClientConfigBuilder {
    config: WebSocketClientConfig,
}

impl WebSocketClientConfigBuilder {
    /// A builder that starts from the defaults of `WebSocketClientConfig`.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the server address for the WebSocket client.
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

    /// Sets the heartbeat interval.
    #[must_use]
    pub const fn with_heartbeat_interval(
        mut self,
        heartbeat_interval: NonZeroIggyDuration,
    ) -> Self {
        self.config.heartbeat_interval = heartbeat_interval;
        self
    }

    /// Sets the read buffer size.
    #[must_use]
    pub const fn with_read_buffer_size(mut self, size: usize) -> Self {
        self.config.ws_config.read_buffer_size = Some(size);
        self
    }

    /// Sets the write buffer size.
    #[must_use]
    pub const fn with_write_buffer_size(mut self, size: usize) -> Self {
        self.config.ws_config.write_buffer_size = Some(size);
        self
    }

    /// Sets the maximum write buffer size.
    #[must_use]
    pub const fn with_max_write_buffer_size(mut self, size: usize) -> Self {
        self.config.ws_config.max_write_buffer_size = Some(size);
        self
    }

    /// Sets the maximum message size.
    #[must_use]
    pub const fn with_max_message_size(mut self, size: usize) -> Self {
        self.config.ws_config.max_message_size = Some(size);
        self
    }

    /// Sets the maximum frame size.
    #[must_use]
    pub const fn with_max_frame_size(mut self, size: usize) -> Self {
        self.config.ws_config.max_frame_size = Some(size);
        self
    }

    /// Sets whether to accept unmasked frames.
    /// Note: Clients should typically keep this as false for RFC compliance.
    #[must_use]
    pub const fn with_accept_unmasked_frames(mut self, accept: bool) -> Self {
        self.config.ws_config.accept_unmasked_frames = accept;
        self
    }

    /// Sets whether to use TLS when connecting to the server.
    #[must_use]
    pub const fn with_tls_enabled(mut self, tls_enabled: bool) -> Self {
        self.config.tls_enabled = tls_enabled;
        self
    }

    /// Sets the domain to use for TLS when connecting to the server.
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

    /// Sets the rack, or zone, of the client. The fetches that store no offset
    /// and read no stored one then go to an in-sync replica in that rack, and
    /// the sends without a key to the partitions whose primary is in it.
    /// `poll_messages` and the reads of a consumer group stay on the primary.
    /// A partition with no such replica, or one that refuses, reads from its
    /// primary.
    #[must_use]
    pub fn with_client_rack(mut self, client_rack: impl Into<String>) -> Self {
        self.config.client_rack = Some(client_rack.into());
        self
    }

    /// Builds the WebSocket client configuration, with the server address
    /// trimmed.
    ///
    /// # Errors
    ///
    /// `IggyError::InvalidIpAddress` when an endpoint of the trimmed server
    /// address is not `host:port` or `[ipv6]:port` with a valid port.
    /// `IggyError::InvalidConfiguration` when the client rack is empty.
    pub fn build(mut self) -> Result<WebSocketClientConfig, IggyError> {
        self.config.server_address = self.config.server_address.trim().to_owned();
        validate_server_addresses(&self.config.server_address)?;
        validate_client_rack(self.config.client_rack.as_deref())?;

        Ok(self.config)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_should_trim_and_validate_server_address() {
        let config = WebSocketClientConfigBuilder::default()
            .with_server_address(" 127.0.0.1:8092 ".to_string())
            .build()
            .expect("expected valid WebSocket server address");

        assert_eq!(config.server_address, "127.0.0.1:8092");
    }

    #[test]
    fn build_should_trim_whitespace_before_validation() {
        let config = WebSocketClientConfigBuilder::default()
            .with_server_address("\n\tlocalhost:8092 \t".to_string())
            .build()
            .expect("expected build() to trim before validation");

        assert_eq!(config.server_address, "localhost:8092");
    }

    #[test]
    fn given_several_nodes_when_building_should_keep_every_node() {
        let config = WebSocketClientConfigBuilder::default()
            .with_server_address(" 10.0.0.1:8092, node-2:8092 ".to_string())
            .build()
            .expect("expected every node of the address to pass");

        assert_eq!(config.server_address, "10.0.0.1:8092, node-2:8092");
    }

    #[test]
    fn given_several_nodes_when_one_has_no_port_should_fail() {
        let result = WebSocketClientConfigBuilder::default()
            .with_server_address("10.0.0.1:8092,node-2".to_string())
            .build();

        assert!(result.is_err());
    }

    #[test]
    fn build_should_fail_for_invalid_server_address() {
        let result = WebSocketClientConfigBuilder::default()
            .with_server_address("127.0.0.1".to_string())
            .build();

        assert!(result.is_err());
    }
}
