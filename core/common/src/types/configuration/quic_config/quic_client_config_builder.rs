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
    QuicClientConfig, validate_client_rack, validate_server_addresses,
};

/// Builder for the QUIC client configuration.
///
/// Allows configuring the QUIC client with custom settings or using defaults:
/// - `client_address`: Default is "127.0.0.1:0" (binds to any address and port that reach the server).
/// - `server_address`: Default is "127.0.0.1:8080".
/// - `server_name`: Default is "localhost".
/// - `auto_login`: Default is `AutoLogin::Disabled`.
/// - `reconnection`: Default is enabled unlimited retries and 1 second interval.
/// - `response_buffer_size`: Default is a reply that holds the largest message, about 64 MB.
/// - `max_concurrent_bidi_streams`: Default is 10,000 streams.
/// - `datagram_send_buffer_size`: Default is 100,000 bytes.
/// - `initial_mtu`: Default is 1200 bytes.
/// - `send_window`: Default is 100,000 bytes.
/// - `receive_window`: Default is 100,000 bytes.
/// - `keep_alive_interval`: Default is 5000 milliseconds.
/// - `max_idle_timeout`: Default is 10,000 milliseconds.
/// - `validate_certificate`: Default is false (certificate validation is disabled).
#[derive(Debug, Default)]
pub struct QuicClientConfigBuilder {
    config: QuicClientConfig,
}

impl QuicClientConfigBuilder {
    /// Creates a new builder instance with default configuration values.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the client address. The default "127.0.0.1:0" stands for any address and port.
    #[must_use]
    pub fn with_client_address(mut self, client_address: String) -> Self {
        self.config.client_address = client_address;
        self
    }

    /// Sets the server address. Defaults to "127.0.0.1:8080".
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

    /// Sets the server name. Defaults to "localhost".
    #[must_use]
    pub fn with_server_name(mut self, server_name: String) -> Self {
        self.config.server_name = server_name;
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

    /// Sets the response buffer size in bytes. Defaults to 10MB (10,000,000 bytes).
    #[must_use]
    pub const fn with_response_buffer_size(mut self, response_buffer_size: u64) -> Self {
        self.config.response_buffer_size = response_buffer_size;
        self
    }

    /// Sets the maximum number of concurrent bidirectional streams. Defaults to 10,000.
    #[must_use]
    pub const fn with_max_concurrent_bidi_streams(
        mut self,
        max_concurrent_bidi_streams: u64,
    ) -> Self {
        self.config.max_concurrent_bidi_streams = max_concurrent_bidi_streams;
        self
    }

    /// Sets the datagram send buffer size in bytes. Defaults to 100,000 bytes.
    #[must_use]
    pub const fn with_datagram_send_buffer_size(mut self, datagram_send_buffer_size: u64) -> Self {
        self.config.datagram_send_buffer_size = datagram_send_buffer_size;
        self
    }

    /// Sets the initial MTU (Maximum Transmission Unit) in bytes. Defaults to 1200 bytes.
    #[must_use]
    pub const fn with_initial_mtu(mut self, initial_mtu: u16) -> Self {
        self.config.initial_mtu = initial_mtu;
        self
    }

    /// Sets the send window size in bytes. Defaults to 100,000 bytes.
    #[must_use]
    pub const fn with_send_window(mut self, send_window: u64) -> Self {
        self.config.send_window = send_window;
        self
    }

    /// Sets the receive window size in bytes. Defaults to 100,000 bytes.
    #[must_use]
    pub const fn with_receive_window(mut self, receive_window: u64) -> Self {
        self.config.receive_window = receive_window;
        self
    }

    /// Sets the keep-alive interval in milliseconds. Defaults to 5000ms.
    #[must_use]
    pub const fn with_keep_alive_interval(mut self, keep_alive_interval: u64) -> Self {
        self.config.keep_alive_interval = keep_alive_interval;
        self
    }

    /// Sets the maximum idle timeout in milliseconds. Defaults to 10,000ms.
    #[must_use]
    pub const fn with_max_idle_timeout(mut self, max_idle_timeout: u64) -> Self {
        self.config.max_idle_timeout = max_idle_timeout;
        self
    }

    /// Enables or disables certificate validation. Defaults to false (disabled).
    #[must_use]
    pub const fn with_validate_certificate(mut self, validate_certificate: bool) -> Self {
        self.config.validate_certificate = validate_certificate;
        self
    }

    /// Sets the heartbeat interval. Defaults to 5000ms.
    #[must_use]
    pub const fn with_heartbeat_interval(mut self, interval: NonZeroIggyDuration) -> Self {
        self.config.heartbeat_interval = interval;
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

    /// Finalizes the builder and returns the `QuicClientConfig`, with the
    /// server address trimmed.
    ///
    /// # Errors
    ///
    /// `IggyError::InvalidIpAddress` when an endpoint of the trimmed server
    /// address is not `host:port` or `[ipv6]:port` with a valid port.
    /// `IggyError::InvalidConfiguration` when the client rack is empty.
    pub fn build(mut self) -> Result<QuicClientConfig, IggyError> {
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
        let config = QuicClientConfigBuilder::default()
            .with_server_address(" 127.0.0.1:8080 ".to_string())
            .build()
            .expect("expected valid QUIC server address");

        assert_eq!(config.server_address, "127.0.0.1:8080");
    }

    #[test]
    fn build_should_trim_whitespace_before_validation() {
        let config = QuicClientConfigBuilder::default()
            .with_server_address("\n\tlocalhost:8080 \t".to_string())
            .build()
            .expect("expected build() to trim before validation");

        assert_eq!(config.server_address, "localhost:8080");
    }

    #[test]
    fn given_several_nodes_when_building_should_keep_every_node() {
        let config = QuicClientConfigBuilder::default()
            .with_server_address(" 10.0.0.1:8080, node-2:8080 ".to_string())
            .build()
            .expect("expected every node of the address to pass");

        assert_eq!(config.server_address, "10.0.0.1:8080, node-2:8080");
    }

    #[test]
    fn given_several_nodes_when_one_has_no_port_should_fail() {
        let result = QuicClientConfigBuilder::default()
            .with_server_address("10.0.0.1:8080,node-2".to_string())
            .build();

        assert!(result.is_err());
    }

    #[test]
    fn build_should_fail_for_invalid_server_address() {
        let result = QuicClientConfigBuilder::default()
            .with_server_address("127.0.0.1".to_string())
            .build();

        assert!(result.is_err());
    }
}
