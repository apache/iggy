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
    Args, ClientError, HttpClientConfig, IggyDuration, IggyError, NonZeroIggyDuration,
    PendingOperationsConfig, QuicClientConfig, QuicClientReconnectionConfig, TcpClientConfig,
    TcpClientReconnectionConfig, WebSocketClient,
};
use crate::quic::quic_client::QuicClient;
use crate::tcp::tcp_client::TcpClient;
use iggy_common::Client;
use iggy_common::{
    AutoLogin, Credentials, TransportProtocol, WebSocketClientConfig,
    WebSocketClientReconnectionConfig, WebSocketConfig,
};
use secrecy::SecretString;
use std::str::FromStr;
use std::sync::Arc;

/// Configuration for the `ClientProvider`.
/// It consists of the following fields:
/// - `transport`: the transport protocol to use (TCP, QUIC, or HTTP).
/// - `http`: the optional configuration for the HTTP transport.
/// - `quic`: the optional configuration for the QUIC transport.
/// - `tcp`: the optional configuration for the TCP transport.
#[derive(Debug)]
pub struct ClientProviderConfig {
    /// The transport protocol to use.
    pub transport: TransportProtocol,
    /// The optional configuration for the HTTP transport.
    pub http: Option<Arc<HttpClientConfig>>,
    /// The optional configuration for the QUIC transport.
    pub quic: Option<Arc<QuicClientConfig>>,
    /// The optional configuration for the TCP transport.
    pub tcp: Option<Arc<TcpClientConfig>>,
    /// The optional configuration for the WebSocket transport.
    pub websocket: Option<Arc<WebSocketClientConfig>>,
}

impl Default for ClientProviderConfig {
    fn default() -> Self {
        Self {
            transport: TransportProtocol::Tcp,
            http: Some(Arc::new(HttpClientConfig::default())),
            quic: Some(Arc::new(QuicClientConfig::default())),
            tcp: Some(Arc::new(TcpClientConfig::default())),
            websocket: Some(Arc::new(WebSocketClientConfig::default())),
        }
    }
}

impl ClientProviderConfig {
    /// Create a new `ClientProviderConfig` from the provided `Args`.
    ///
    /// # Errors
    ///
    /// The errors of [`Self::from_args_set_autologin`].
    pub fn from_args(args: crate::prelude::Args) -> Result<Self, ClientError> {
        Self::from_args_set_autologin(args, true)
    }

    /// Create a new `ClientProviderConfig` from the provided `Args` with possibility to enable or disable
    /// auto login option for TCP or QUIC protocols.
    ///
    /// # Errors
    ///
    /// [`ClientError::InvalidTransport`] for an unknown transport, and
    /// [`IggyError::InvalidConfiguration`] when a heartbeat or reconnection duration does not parse.
    pub fn from_args_set_autologin(
        args: crate::prelude::Args,
        auto_login: bool,
    ) -> Result<Self, ClientError> {
        let transport = TransportProtocol::from_str(&args.transport)
            .map_err(|_| ClientError::InvalidTransport(args.transport.clone()))?;
        let mut config = Self {
            transport,
            http: None,
            quic: None,
            tcp: None,
            websocket: None,
        };
        match config.transport {
            TransportProtocol::Quic => config.quic = Some(Arc::new(quic_config(args, auto_login)?)),
            TransportProtocol::Http => {
                config.http = Some(Arc::new(HttpClientConfig {
                    api_url: args.http_api_url,
                    retries: args.http_retries,
                    ..Default::default()
                }));
            }
            TransportProtocol::Tcp => config.tcp = Some(Arc::new(tcp_config(args, auto_login)?)),
            TransportProtocol::WebSocket => {
                config.websocket = Some(Arc::new(websocket_config(args, auto_login)?));
            }
        }

        Ok(config)
    }
}

/// Create a default `IggyClient` with the default configuration.
///
/// # Errors
///
/// The errors of [`get_client`].
pub async fn get_default_client_() -> Result<IggyClient, ClientError> {
    get_client(Arc::new(ClientProviderConfig::default())).await
}

/// Create a `IggyClient` for the specific transport based on the provided configuration.
///
/// # Errors
///
/// The errors of [`get_raw_client`], and the error of building the `IggyClient`.
pub async fn get_client(config: Arc<ClientProviderConfig>) -> Result<IggyClient, ClientError> {
    let client = get_raw_connected_client(config).await?;
    Ok(IggyClient::builder().with_client(client).build()?)
}

/// Create a `Client` for the specific transport based on the provided configuration.
///
/// # Errors
///
/// The errors of [`get_raw_client`].
pub async fn get_raw_connected_client(
    config: Arc<ClientProviderConfig>,
) -> Result<ClientWrapper, ClientError> {
    get_raw_client(config, true).await
}

/// Create a `Client` for the specific transport based on the provided configuration.
///
/// # Errors
///
/// [`IggyError::InvalidConfiguration`] when `config` has no configuration for its transport,
/// the error of creating the client, and with `establish_connection` the error of connecting.
pub async fn get_raw_client(
    config: Arc<ClientProviderConfig>,
    establish_connection: bool,
) -> Result<ClientWrapper, ClientError> {
    match config.transport {
        TransportProtocol::Quic => {
            let quic_config = config
                .quic
                .as_ref()
                .ok_or(IggyError::InvalidConfiguration)?;
            let client = QuicClient::create(Arc::clone(quic_config))?;
            if establish_connection {
                Client::connect(&client).await?;
            }
            Ok(ClientWrapper::Quic(client))
        }
        TransportProtocol::Http => {
            let http_config = config
                .http
                .as_ref()
                .ok_or(IggyError::InvalidConfiguration)?;
            let client = HttpClient::create(Arc::clone(http_config))?;
            Ok(ClientWrapper::Http(client))
        }
        TransportProtocol::Tcp => {
            let tcp_config = config.tcp.as_ref().ok_or(IggyError::InvalidConfiguration)?;
            let client = TcpClient::create(Arc::clone(tcp_config))?;
            if establish_connection {
                Client::connect(&client).await?;
            }
            Ok(ClientWrapper::Tcp(client))
        }
        TransportProtocol::WebSocket => {
            let websocket_config = config
                .websocket
                .as_ref()
                .ok_or(IggyError::InvalidConfiguration)?;
            let client = WebSocketClient::create(Arc::clone(websocket_config))?;
            if establish_connection {
                Client::connect(&client).await?;
            }
            Ok(ClientWrapper::WebSocket(client))
        }
    }
}

fn quic_config(args: Args, auto_login: bool) -> Result<QuicClientConfig, IggyError> {
    Ok(QuicClientConfig {
        pending_operations: PendingOperationsConfig::default(),
        client_address: args.quic_client_address,
        server_address: args.quic_server_address,
        server_name: args.quic_server_name,
        heartbeat_interval: NonZeroIggyDuration::from_str(&args.quic_heartbeat_interval)
            .map_err(|_| IggyError::InvalidConfiguration)?,
        reconnection: QuicClientReconnectionConfig {
            enabled: args.quic_reconnection_enabled,
            max_retries: args.quic_reconnection_max_retries,
            interval: NonZeroIggyDuration::from_str(&args.quic_reconnection_interval)
                .map_err(|_| IggyError::InvalidConfiguration)?,
            reestablish_after: IggyDuration::from_str(&args.quic_reconnection_reestablish_after)
                .map_err(|_| IggyError::InvalidConfiguration)?,
        },
        auto_login: auto_login_of(auto_login, args.username, args.password),
        response_buffer_size: args.quic_response_buffer_size,
        max_concurrent_bidi_streams: args.quic_max_concurrent_bidi_streams,
        datagram_send_buffer_size: args.quic_datagram_send_buffer_size,
        initial_mtu: args.quic_initial_mtu,
        send_window: args.quic_send_window,
        receive_window: args.quic_receive_window,
        keep_alive_interval: args.quic_keep_alive_interval,
        max_idle_timeout: args.quic_max_idle_timeout,
        validate_certificate: args.quic_validate_certificate,
        client_rack: None,
    })
}

fn tcp_config(args: Args, auto_login: bool) -> Result<TcpClientConfig, IggyError> {
    Ok(TcpClientConfig {
        pending_operations: PendingOperationsConfig::default(),
        server_address: args.tcp_server_address,
        tls_enabled: args.tcp_tls_enabled,
        tls_domain: args.tcp_tls_domain,
        tls_ca_file: args.tcp_tls_ca_file,
        tls_validate_certificate: true,
        nodelay: args.tcp_nodelay,
        ipc_enabled: false,
        heartbeat_interval: NonZeroIggyDuration::from_str(&args.tcp_heartbeat_interval)
            .map_err(|_| IggyError::InvalidConfiguration)?,
        reconnection: TcpClientReconnectionConfig {
            enabled: args.tcp_reconnection_enabled,
            max_retries: args.tcp_reconnection_max_retries,
            interval: NonZeroIggyDuration::from_str(&args.tcp_reconnection_interval)
                .map_err(|_| IggyError::InvalidConfiguration)?,
            reestablish_after: IggyDuration::from_str(&args.tcp_reconnection_reestablish_after)
                .map_err(|_| IggyError::InvalidConfiguration)?,
        },
        auto_login: auto_login_of(auto_login, args.username, args.password),
        client_rack: None,
    })
}

fn websocket_config(args: Args, auto_login: bool) -> Result<WebSocketClientConfig, IggyError> {
    Ok(WebSocketClientConfig {
        pending_operations: PendingOperationsConfig::default(),
        server_address: args.websocket_server_address,
        heartbeat_interval: NonZeroIggyDuration::from_str(&args.websocket_heartbeat_interval)
            .map_err(|_| IggyError::InvalidConfiguration)?,
        reconnection: WebSocketClientReconnectionConfig {
            enabled: args.websocket_reconnection_enabled,
            max_retries: args.websocket_reconnection_max_retries,
            interval: NonZeroIggyDuration::from_str(&args.websocket_reconnection_interval)
                .map_err(|_| IggyError::InvalidConfiguration)?,
            reestablish_after: IggyDuration::from_str(
                &args.websocket_reconnection_reestablish_after,
            )
            .map_err(|_| IggyError::InvalidConfiguration)?,
        },
        auto_login: auto_login_of(auto_login, args.username, args.password),
        ws_config: WebSocketConfig::default(),
        tls_enabled: args.websocket_tls_enabled,
        tls_domain: args.websocket_tls_domain,
        tls_ca_file: args.websocket_tls_ca_file,
        tls_validate_certificate: args.websocket_tls_validate_certificate,
        client_rack: None,
    })
}

fn auto_login_of(enabled: bool, username: String, password: String) -> AutoLogin {
    if enabled {
        AutoLogin::Enabled(Credentials::UsernamePassword(
            username,
            SecretString::from(password),
        ))
    } else {
        AutoLogin::Disabled
    }
}
