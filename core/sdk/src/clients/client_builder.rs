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

use crate::client_wrappers::client_wrapper::ClientWrapper;
use crate::clients::client::IggyClient;
use crate::http::http_client::HttpClient;
use crate::prelude::{
    AutoLogin, EncryptorKind, HttpClientConfigBuilder, IggyDuration, IggyError,
    NonZeroIggyDuration, Partitioner, PendingOperationsConfig, QuicClientConfigBuilder,
    TcpClientConfigBuilder, WebSocketClientConfigBuilder,
};
use crate::quic::quic_client::QuicClient;
use crate::tcp::tcp_client::TcpClient;
use crate::websocket::websocket_client::WebSocketClient;
use iggy_common::{ConnectionStringUtils, TransportProtocol};
use std::sync::Arc;
use tracing::error;

/// The builder for the `IggyClient` instance, which allows to configure and provide custom implementations for the partitioner, encryptor or message handler.
#[derive(Debug, Default)]
pub struct IggyClientBuilder {
    client: Option<ClientWrapper>,
    partitioner: Option<Arc<dyn Partitioner>>,
    encryptor: Option<Arc<EncryptorKind>>,
}

impl IggyClientBuilder {
    /// Creates a new `IggyClientBuilder`.
    /// This is not enough to build the `IggyClient` instance. You need to provide the client configuration or the client implementation for the specific transport.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a new `IggyClientBuilder` from the provided connection string.
    ///
    /// # Errors
    ///
    /// [`IggyError::InvalidConnectionString`] for an empty string, another scheme or an unknown
    /// transport name, else an error of the `from_connection_string` of the transport client
    /// that the scheme names.
    pub fn from_connection_string(connection_string: &str) -> Result<Self, IggyError> {
        let mut builder = Self::new();

        match ConnectionStringUtils::parse_protocol(connection_string)? {
            TransportProtocol::Tcp => {
                builder.client = Some(ClientWrapper::Tcp(TcpClient::from_connection_string(
                    connection_string,
                )?));
            }
            TransportProtocol::Quic => {
                builder.client = Some(ClientWrapper::Quic(QuicClient::from_connection_string(
                    connection_string,
                )?));
            }
            TransportProtocol::Http => {
                builder.client = Some(ClientWrapper::Http(HttpClient::from_connection_string(
                    connection_string,
                )?));
            }
            TransportProtocol::WebSocket => {
                builder.client = Some(ClientWrapper::WebSocket(
                    WebSocketClient::from_connection_string(connection_string)?,
                ));
            }
        }

        Ok(builder)
    }

    /// Apply the provided client implementation for the specific transport. Setting client clears the client config.
    #[must_use]
    pub fn with_client(mut self, client: ClientWrapper) -> Self {
        self.client = Some(client);
        self
    }

    /// Use the custom partitioner implementation.
    #[must_use]
    pub fn with_partitioner(mut self, partitioner: Arc<dyn Partitioner>) -> Self {
        self.partitioner = Some(partitioner);
        self
    }

    /// Use the custom encryptor implementation.
    #[must_use]
    pub fn with_encryptor(mut self, encryptor: Arc<EncryptorKind>) -> Self {
        self.encryptor = Some(encryptor);
        self
    }

    /// This method provides fluent API for the TCP client configuration.
    /// It returns the `TcpClientBuilder` instance, which allows to configure the TCP client with custom settings or using defaults.
    /// This should be called after the non-protocol specific methods, such as `with_partitioner`, `with_encryptor` or `with_message_handler`.
    pub fn with_tcp(self) -> TcpClientBuilder {
        TcpClientBuilder {
            config: TcpClientConfigBuilder::default(),
            parent_builder: self,
        }
    }

    /// This method provides fluent API for the QUIC client configuration.
    /// It returns the `QuicClientBuilder` instance, which allows to configure the QUIC client with custom settings or using defaults.
    /// This should be called after the non-protocol specific methods, such as `with_partitioner`, `with_encryptor` or `with_message_handler`.
    pub fn with_quic(self) -> QuicClientBuilder {
        QuicClientBuilder {
            config: QuicClientConfigBuilder::default(),
            parent_builder: self,
        }
    }

    /// This method provides fluent API for the HTTP client configuration.
    /// It returns the `HttpClientBuilder` instance, which allows to configure the HTTP client with custom settings or using defaults.
    /// This should be called after the non-protocol specific methods, such as `with_partitioner`, `with_encryptor` or `with_message_handler`.
    pub fn with_http(self) -> HttpClientBuilder {
        HttpClientBuilder {
            config: HttpClientConfigBuilder::default(),
            parent_builder: self,
        }
    }

    /// This method provides fluent API for the WebSocket client configuration.
    /// It returns the `WebSocketClientBuilder` instance, which allows to configure the WebSocket client with custom settings or using defaults.
    /// This should be called after the non-protocol specific methods, such as `with_partitioner`, `with_encryptor` or `with_message_handler`.
    pub fn with_websocket(self) -> WebSocketClientBuilder {
        WebSocketClientBuilder {
            config: WebSocketClientConfigBuilder::default(),
            parent_builder: self,
        }
    }

    /// Build the `IggyClient` instance.
    /// This method returns an error if the client is not provided.
    /// If the client is provided, it creates the `IggyClient` instance with the provided configuration.
    /// To provide the client configuration, use the `with_tcp`, `with_quic` or `with_http` methods.
    ///
    /// # Errors
    ///
    /// [`IggyError::InvalidConfiguration`] when no client was provided.
    pub fn build(self) -> Result<IggyClient, IggyError> {
        let Some(client) = self.client else {
            error!("Client is not provided");
            return Err(IggyError::InvalidConfiguration);
        };

        Ok(IggyClient::create(client, self.partitioner, self.encryptor))
    }
}

/// Configures the TCP client of an [`IggyClientBuilder`]. Get one with
/// [`IggyClientBuilder::with_tcp`].
#[derive(Debug, Default)]
pub struct TcpClientBuilder {
    config: TcpClientConfigBuilder,
    parent_builder: IggyClientBuilder,
}

impl TcpClientBuilder {
    /// Sets the server address for the TCP client: one `host:port`, or several nodes of one
    /// cluster separated by commas, which the client tries in order when it signs in.
    #[must_use]
    pub fn with_server_address(mut self, server_address: String) -> Self {
        self.config = self.config.with_server_address(server_address);
        self
    }

    /// Sets the shared capacity for active and retained mutation frames.
    #[must_use]
    pub fn with_pending_operations(mut self, pending_operations: PendingOperationsConfig) -> Self {
        self.config = self.config.with_pending_operations(pending_operations);
        self
    }

    /// Sets the auto sign in during connection.
    #[must_use]
    pub fn with_auto_sign_in(mut self, auto_sign_in: AutoLogin) -> Self {
        self.config = self.config.with_auto_sign_in(auto_sign_in);
        self
    }

    /// Sets the number of max retries when connecting to the server.
    #[must_use]
    pub fn with_reconnection_max_retries(mut self, reconnection_retries: Option<u32>) -> Self {
        self.config = self
            .config
            .with_reconnection_max_retries(reconnection_retries);
        self
    }

    /// Sets the interval between retries when connecting to the server.
    #[must_use]
    pub fn with_reconnection_interval(
        mut self,
        reconnection_interval: NonZeroIggyDuration,
    ) -> Self {
        self.config = self
            .config
            .with_reconnection_interval(reconnection_interval);
        self
    }

    /// Sets the cooldown before reconnecting after a previously successful connection.
    #[must_use]
    pub fn with_reestablish_after(mut self, reestablish_after: IggyDuration) -> Self {
        self.config = self.config.with_reestablish_after(reestablish_after);
        self
    }

    /// Sets whether to use TLS when connecting to the server.
    #[must_use]
    pub fn with_tls_enabled(mut self, tls_enabled: bool) -> Self {
        self.config = self.config.with_tls_enabled(tls_enabled);
        self
    }

    /// Sets the domain to use for TLS when connecting to the server.
    #[must_use]
    pub fn with_tls_domain(mut self, tls_domain: String) -> Self {
        self.config = self.config.with_tls_domain(tls_domain);
        self
    }

    /// Sets the path to the CA file for TLS.
    #[must_use]
    pub fn with_tls_ca_file(mut self, tls_ca_file: String) -> Self {
        self.config = self.config.with_tls_ca_file(tls_ca_file);
        self
    }

    /// Sets whether to validate the TLS certificate.
    #[must_use]
    pub fn with_tls_validate_certificate(mut self, tls_validate_certificate: bool) -> Self {
        self.config = self
            .config
            .with_tls_validate_certificate(tls_validate_certificate);
        self
    }

    /// Sets the nodelay option for the TCP socket.
    #[must_use]
    pub fn with_no_delay(mut self) -> Self {
        self.config = self.config.with_no_delay();
        self
    }

    /// Sets the rack, or zone, of this client.
    ///
    /// A partition reader and a consumer without a group then read from an
    /// in-sync replica in this rack, unless they store offsets on read or
    /// start from a stored one, and balanced sends prefer the partitions whose
    /// primary is in it. `poll_messages` and the reads of a consumer group stay
    /// on the primary. The rack needs the `read_topic` permission to list the
    /// in-sync replicas, so it has no effect without it.
    #[must_use]
    pub fn with_client_rack(mut self, client_rack: impl Into<String>) -> Self {
        self.config = self.config.with_client_rack(client_rack);
        self
    }

    /// Sets whether the client tries to move each connection to a server on the same
    /// host to the shared memory link. The client connects and signs in over TCP
    /// first, and a connection that cannot use the link stays on TCP.
    ///
    /// Needs the cargo feature `ipc` of this crate, on Linux. Otherwise the client
    /// logs one warning and uses TCP.
    ///
    /// Each attempt to move a connection to the link binds one socket on a short
    /// thread that has a umask of its own (`unshare(CLONE_FS)`), so the umask of
    /// the process never changes. If the kernel refuses that call, for example
    /// under the default seccomp profile of Docker, the connection stays on TCP.
    #[must_use]
    pub fn with_ipc_enabled(mut self, ipc_enabled: bool) -> Self {
        self.config = self.config.with_ipc_enabled(ipc_enabled);
        self
    }

    /// Builds the parent `IggyClient` with TCP configuration.
    ///
    /// # Errors
    ///
    /// [`IggyError::InvalidIpAddress`] when the server address is not `host:port` or
    /// `[ipv6]:port` with a valid port.
    pub fn build(self) -> Result<IggyClient, IggyError> {
        let client = TcpClient::create(Arc::new(self.config.build()?))?;
        let client = self
            .parent_builder
            .with_client(ClientWrapper::Tcp(client))
            .build()?;
        Ok(client)
    }
}

/// Configures the QUIC client of an [`IggyClientBuilder`]. Get one with
/// [`IggyClientBuilder::with_quic`].
#[derive(Debug, Default)]
pub struct QuicClientBuilder {
    config: QuicClientConfigBuilder,
    parent_builder: IggyClientBuilder,
}

impl QuicClientBuilder {
    /// Sets the server address for the QUIC client: one `host:port`, or several nodes of one
    /// cluster separated by commas, which the client tries in order when it signs in.
    #[must_use]
    pub fn with_server_address(mut self, server_address: String) -> Self {
        self.config = self.config.with_server_address(server_address);
        self
    }

    /// Sets the shared capacity for active and retained mutation frames.
    #[must_use]
    pub fn with_pending_operations(mut self, pending_operations: PendingOperationsConfig) -> Self {
        self.config = self.config.with_pending_operations(pending_operations);
        self
    }

    /// Sets the auto sign in during connection.
    #[must_use]
    pub fn with_auto_sign_in(mut self, auto_sign_in: AutoLogin) -> Self {
        self.config = self.config.with_auto_sign_in(auto_sign_in);
        self
    }

    /// Sets the number of retries when connecting to the server.
    #[must_use]
    pub fn with_reconnection_max_retries(mut self, reconnection_retries: Option<u32>) -> Self {
        self.config = self
            .config
            .with_reconnection_max_retries(reconnection_retries);
        self
    }

    /// Sets the interval between retries when connecting to the server.
    #[must_use]
    pub fn with_reconnection_interval(
        mut self,
        reconnection_interval: NonZeroIggyDuration,
    ) -> Self {
        self.config = self
            .config
            .with_reconnection_interval(reconnection_interval);
        self
    }

    /// Sets the cooldown before reconnecting after a previously successful connection.
    #[must_use]
    pub fn with_reestablish_after(mut self, reestablish_after: IggyDuration) -> Self {
        self.config = self.config.with_reestablish_after(reestablish_after);
        self
    }

    /// Sets the server name for the QUIC client.
    #[must_use]
    pub fn with_server_name(mut self, server_name: String) -> Self {
        self.config = self.config.with_server_name(server_name);
        self
    }

    /// Sets the rack, or zone, of this client.
    ///
    /// A partition reader and a consumer without a group then read from an
    /// in-sync replica in this rack, unless they store offsets on read or
    /// start from a stored one, and balanced sends prefer the partitions whose
    /// primary is in it. `poll_messages` and the reads of a consumer group stay
    /// on the primary. The rack needs the `read_topic` permission to list the
    /// in-sync replicas, so it has no effect without it.
    #[must_use]
    pub fn with_client_rack(mut self, client_rack: impl Into<String>) -> Self {
        self.config = self.config.with_client_rack(client_rack);
        self
    }

    /// Builds the parent `IggyClient` with QUIC configuration.
    ///
    /// # Errors
    ///
    /// [`IggyError::InvalidIpAddress`] when the server address is not `host:port` or
    /// `[ipv6]:port` with a valid port, else an error of [`QuicClient::create`].
    pub fn build(self) -> Result<IggyClient, IggyError> {
        let client = QuicClient::create(Arc::new(self.config.build()?))?;
        let client = self
            .parent_builder
            .with_client(ClientWrapper::Quic(client))
            .build()?;
        Ok(client)
    }
}

/// Configures the HTTP client of an [`IggyClientBuilder`]. Get one with
/// [`IggyClientBuilder::with_http`].
#[derive(Debug, Default)]
pub struct HttpClientBuilder {
    config: HttpClientConfigBuilder,
    parent_builder: IggyClientBuilder,
}

impl HttpClientBuilder {
    /// Sets the server address for the HTTP client.
    #[must_use]
    pub fn with_api_url(mut self, api_url: String) -> Self {
        self.config = self.config.with_api_url(api_url);
        self
    }

    /// Sets the number of retries for the HTTP client.
    #[must_use]
    pub fn with_retries(mut self, retries: u32) -> Self {
        self.config = self.config.with_retries(retries);
        self
    }

    /// Sets the JWT for A2A (Agent-to-Agent) authentication.
    #[must_use]
    pub fn with_jwt(mut self, token: String) -> Self {
        self.config = self.config.with_jwt(token);
        self
    }

    /// Builds the parent `IggyClient` with HTTP configuration.
    ///
    /// # Errors
    ///
    /// [`IggyError::CannotParseUrl`] or [`IggyError::InvalidApiUrl`] when the API URL is not
    /// `http://host:port` or `https://host:port`.
    pub fn build(self) -> Result<IggyClient, IggyError> {
        let client = HttpClient::create(Arc::new(self.config.build()?))?;
        let client = self
            .parent_builder
            .with_client(ClientWrapper::Http(client))
            .build()?;
        Ok(client)
    }
}

/// Configures the WebSocket client of an [`IggyClientBuilder`]. Get one with
/// [`IggyClientBuilder::with_websocket`].
pub struct WebSocketClientBuilder {
    config: WebSocketClientConfigBuilder,
    parent_builder: IggyClientBuilder,
}

impl WebSocketClientBuilder {
    /// Sets the server address for the WebSocket client: one `host:port`, or several nodes of one
    /// cluster separated by commas, which the client tries in order when it signs in.
    #[must_use]
    pub fn with_server_address(mut self, server_address: String) -> Self {
        self.config = self.config.with_server_address(server_address);
        self
    }

    /// Sets the shared capacity for active and retained mutation frames.
    #[must_use]
    pub fn with_pending_operations(mut self, pending_operations: PendingOperationsConfig) -> Self {
        self.config = self.config.with_pending_operations(pending_operations);
        self
    }

    /// Sets the auto sign in during connection.
    #[must_use]
    pub fn with_auto_sign_in(mut self, auto_sign_in: AutoLogin) -> Self {
        self.config = self.config.with_auto_sign_in(auto_sign_in);
        self
    }

    /// Sets the number of retries when connecting to the server.
    #[must_use]
    pub fn with_reconnection_max_retries(mut self, reconnection_retries: Option<u32>) -> Self {
        self.config = self
            .config
            .with_reconnection_max_retries(reconnection_retries);
        self
    }

    /// Sets the interval between retries when connecting to the server.
    #[must_use]
    pub fn with_reconnection_interval(
        mut self,
        reconnection_interval: NonZeroIggyDuration,
    ) -> Self {
        self.config = self
            .config
            .with_reconnection_interval(reconnection_interval);
        self
    }

    /// Sets the cooldown before reconnecting after a previously successful connection.
    #[must_use]
    pub fn with_reestablish_after(mut self, reestablish_after: IggyDuration) -> Self {
        self.config = self.config.with_reestablish_after(reestablish_after);
        self
    }

    /// Sets whether to use TLS when connecting to the server.
    #[must_use]
    pub fn with_tls_enabled(mut self, tls_enabled: bool) -> Self {
        self.config = self.config.with_tls_enabled(tls_enabled);
        self
    }

    /// Sets the domain to use for TLS when connecting to the server.
    #[must_use]
    pub fn with_tls_domain(mut self, tls_domain: String) -> Self {
        self.config = self.config.with_tls_domain(tls_domain);
        self
    }

    /// Sets the path to the CA file for TLS.
    #[must_use]
    pub fn with_tls_ca_file(mut self, tls_ca_file: String) -> Self {
        self.config = self.config.with_tls_ca_file(tls_ca_file);
        self
    }

    /// Sets whether to validate the TLS certificate.
    #[must_use]
    pub fn with_tls_validate_certificate(mut self, tls_validate_certificate: bool) -> Self {
        self.config = self
            .config
            .with_tls_validate_certificate(tls_validate_certificate);
        self
    }

    /// Sets the rack, or zone, of this client.
    ///
    /// A partition reader and a consumer without a group then read from an
    /// in-sync replica in this rack, unless they store offsets on read or
    /// start from a stored one, and balanced sends prefer the partitions whose
    /// primary is in it. `poll_messages` and the reads of a consumer group stay
    /// on the primary. The rack needs the `read_topic` permission to list the
    /// in-sync replicas, so it has no effect without it.
    #[must_use]
    pub fn with_client_rack(mut self, client_rack: impl Into<String>) -> Self {
        self.config = self.config.with_client_rack(client_rack);
        self
    }

    /// Builds the parent `IggyClient` with WebSocket configuration.
    ///
    /// # Errors
    ///
    /// [`IggyError::InvalidIpAddress`] when the server address is not `host:port` or
    /// `[ipv6]:port` with a valid port, else an error of [`WebSocketClient::create`].
    pub fn build(self) -> Result<IggyClient, IggyError> {
        let client = WebSocketClient::create(Arc::new(self.config.build()?))?;
        let client = self
            .parent_builder
            .with_client(ClientWrapper::WebSocket(client))
            .build()?;
        Ok(client)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn should_fail_with_empty_connection_string() {
        let value = "";
        let client_builder = IggyClientBuilder::from_connection_string(value);
        assert!(client_builder.is_err());
    }

    #[test]
    fn should_fail_without_username() {
        let connection_string_prefix = "iggy+";
        let protocol = TransportProtocol::Tcp;
        let server_address = "127.0.0.1";
        let port = "1234";
        let username = "";
        let password = "secret";
        let value = format!(
            "{connection_string_prefix}{protocol}://{username}:{password}@{server_address}:{port}"
        );
        let client_builder = IggyClientBuilder::from_connection_string(&value);
        assert!(client_builder.is_err());
    }

    #[test]
    fn should_fail_without_password() {
        let connection_string_prefix = "iggy+";
        let protocol = TransportProtocol::Tcp;
        let server_address = "127.0.0.1";
        let port = "1234";
        let username = "user";
        let password = "";
        let value = format!(
            "{connection_string_prefix}{protocol}://{username}:{password}@{server_address}:{port}"
        );
        let client_builder = IggyClientBuilder::from_connection_string(&value);
        assert!(client_builder.is_err());
    }

    #[test]
    fn should_fail_without_server_address() {
        let connection_string_prefix = "iggy+";
        let protocol = TransportProtocol::Tcp;
        let server_address = "";
        let port = "1234";
        let username = "user";
        let password = "secret";
        let value = format!(
            "{connection_string_prefix}{protocol}://{username}:{password}@{server_address}:{port}"
        );
        let client_builder = IggyClientBuilder::from_connection_string(&value);
        assert!(client_builder.is_err());
    }

    #[test]
    fn should_fail_without_port() {
        let connection_string_prefix = "iggy+";
        let protocol = TransportProtocol::Tcp;
        let server_address = "127.0.0.1";
        let port = "";
        let username = "user";
        let password = "secret";
        let value = format!(
            "{connection_string_prefix}{protocol}://{username}:{password}@{server_address}:{port}"
        );
        let client_builder = IggyClientBuilder::from_connection_string(&value);
        assert!(client_builder.is_err());
    }

    #[test]
    fn should_fail_with_invalid_prefix() {
        let connection_string_prefix = "invalid+";
        let protocol = TransportProtocol::Tcp;
        let server_address = "127.0.0.1";
        let port = "1234";
        let username = "user";
        let password = "secret";
        let value = format!(
            "{connection_string_prefix}{protocol}://{username}:{password}@{server_address}:{port}"
        );
        let client_builder = IggyClientBuilder::from_connection_string(&value);
        assert!(client_builder.is_err());
    }

    #[test]
    fn should_succeed_with_default_prefix() {
        let default_connection_string_prefix = "iggy://";
        let server_address = "127.0.0.1";
        let port = "1234";
        let username = "user";
        let password = "secret";
        let value = format!(
            "{default_connection_string_prefix}{username}:{password}@{server_address}:{port}"
        );
        let client_builder = IggyClientBuilder::from_connection_string(&value);
        assert!(client_builder.is_ok());
    }

    #[test]
    fn should_pass_ipc_to_tcp_client_config() {
        let tcp_builder = || IggyClientBuilder::new().with_tcp().with_ipc_enabled(true);
        let config = tcp_builder().config.build().unwrap();
        assert!(config.ipc_enabled);
        assert!(tcp_builder().build().is_ok());

        let value = "iggy+tcp://user:secret@127.0.0.1:1234?ipc=true";
        let client_builder = IggyClientBuilder::from_connection_string(value);
        assert!(client_builder.is_ok());
    }

    #[test]
    fn given_a_client_rack_when_building_should_pass_it_to_every_binary_transport() {
        let tcp = IggyClientBuilder::new()
            .with_tcp()
            .with_client_rack("zone-a")
            .config
            .build()
            .unwrap();
        let quic = IggyClientBuilder::new()
            .with_quic()
            .with_client_rack("zone-a")
            .config
            .build()
            .unwrap();
        let websocket = IggyClientBuilder::new()
            .with_websocket()
            .with_client_rack("zone-a")
            .config
            .build()
            .unwrap();

        assert_eq!(tcp.client_rack.as_deref(), Some("zone-a"));
        assert_eq!(quic.client_rack.as_deref(), Some("zone-a"));
        assert_eq!(websocket.client_rack.as_deref(), Some("zone-a"));
    }

    #[test]
    fn should_succeed_with_tcp_protocol() {
        let connection_string_prefix = "iggy+";
        let protocol = TransportProtocol::Tcp;
        let server_address = "127.0.0.1";
        let port = "1234";
        let username = "user";
        let password = "secret";
        let value = format!(
            "{connection_string_prefix}{protocol}://{username}:{password}@{server_address}:{port}"
        );
        let client_builder = IggyClientBuilder::from_connection_string(&value);
        assert!(client_builder.is_ok());
    }

    #[test]
    fn should_succeed_with_tcp_protocol_using_pat() {
        let connection_string_prefix = "iggy+";
        let protocol = TransportProtocol::Tcp;
        let server_address = "127.0.0.1";
        let port = "1234";
        let pat = "iggypat-1234567890abcdef";
        let value = format!("{connection_string_prefix}{protocol}://{pat}@{server_address}:{port}");
        let client_builder = IggyClientBuilder::from_connection_string(&value);
        assert!(client_builder.is_ok());
    }

    #[tokio::test]
    async fn should_succeed_with_quic_protocol() {
        let connection_string_prefix = "iggy+";
        let protocol = TransportProtocol::Quic;
        let server_address = "127.0.0.1";
        let port = "1234";
        let username = "user";
        let password = "secret";
        let value = format!(
            "{connection_string_prefix}{protocol}://{username}:{password}@{server_address}:{port}"
        );
        let client_builder = IggyClientBuilder::from_connection_string(&value);
        assert!(client_builder.is_ok());
    }

    #[tokio::test]
    async fn should_succeed_with_quic_protocol_using_pat() {
        let connection_string_prefix = "iggy+";
        let protocol = TransportProtocol::Quic;
        let server_address = "127.0.0.1";
        let port = "1234";
        let pat = "iggypat-1234567890abcdef";
        let value = format!("{connection_string_prefix}{protocol}://{pat}@{server_address}:{port}");
        let client_builder = IggyClientBuilder::from_connection_string(&value);
        assert!(client_builder.is_ok());
    }

    #[test]
    fn should_succeed_with_http_protocol() {
        let connection_string_prefix = "iggy+";
        let protocol = TransportProtocol::Http;
        let server_address = "127.0.0.1";
        let port = "1234";
        let username = "user";
        let password = "secret";
        let value = format!(
            "{connection_string_prefix}{protocol}://{username}:{password}@{server_address}:{port}"
        );
        let client_builder = IggyClientBuilder::from_connection_string(&value);
        assert!(client_builder.is_ok());
    }

    #[test]
    fn should_succeed_with_http_protocol_with_pat() {
        let connection_string_prefix = "iggy+";
        let protocol = TransportProtocol::Http;
        let server_address = "127.0.0.1";
        let port = "1234";
        let pat = "iggypat-1234567890abcdef";
        let value = format!("{connection_string_prefix}{protocol}://{pat}@{server_address}:{port}");
        let client_builder = IggyClientBuilder::from_connection_string(&value);
        assert!(client_builder.is_ok());
    }

    #[tokio::test]
    async fn given_several_nodes_when_building_a_quic_client_should_keep_every_node() {
        let client = IggyClientBuilder::new()
            .with_quic()
            .with_server_address("127.0.0.1:8080, node-2:8080".to_string())
            .build()
            .expect("expected every node of the address to pass");

        assert_eq!(
            client.get_connection_info().await.server_address,
            "127.0.0.1:8080"
        );
    }

    #[tokio::test]
    async fn given_several_nodes_when_building_a_websocket_client_should_keep_every_node() {
        let client = IggyClientBuilder::new()
            .with_websocket()
            .with_server_address("127.0.0.1:8092, node-2:8092".to_string())
            .build()
            .expect("expected every node of the address to pass");

        assert_eq!(
            client.get_connection_info().await.server_address,
            "127.0.0.1:8092"
        );
    }
}
