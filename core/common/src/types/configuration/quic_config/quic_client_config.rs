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
    AutoLogin, ConnectionString, ConnectionStringOptions, NonZeroIggyDuration,
    PendingOperationsConfig, QuicClientReconnectionConfig, QuicConnectionStringOptions,
};
use iggy_binary_protocol::MAX_RECORD_REPLY_SIZE;
use std::str::FromStr;

/// Configuration for the QUIC client.
#[derive(Debug, Clone)]
pub struct QuicClientConfig {
    /// The address to bind the QUIC client to. The default value `127.0.0.1:0` stands for any
    /// address and port of the address family of the server, and any other value binds as given.
    pub client_address: String,
    /// The address of the QUIC server to connect to, or the addresses of several nodes of one cluster separated by
    /// commas. The client signs in on the first node that answers. While another node follows, it
    /// waits at most 5 s for a sign-in that a node accepted the connection for.
    pub server_address: String,
    /// The server name to use.
    pub server_name: String,
    /// Whether to automatically login user after establishing connection.
    pub auto_login: AutoLogin,
    /// Shared limits across this client's mutation lanes.
    pub pending_operations: PendingOperationsConfig,
    /// Whether and how to reconnect after a connection is lost.
    pub reconnection: QuicClientReconnectionConfig,
    /// The size of the response buffer.
    pub response_buffer_size: u64,
    /// The maximum number of concurrent bidirectional streams.
    pub max_concurrent_bidi_streams: u64,
    /// The size of the datagram send buffer.
    pub datagram_send_buffer_size: u64,
    /// The initial MTU.
    pub initial_mtu: u16,
    /// The send window.
    pub send_window: u64,
    /// The receive window.
    pub receive_window: u64,
    /// The keep alive interval.
    pub keep_alive_interval: u64,
    /// The maximum idle timeout.
    pub max_idle_timeout: u64,
    /// Whether to validate the server certificate.
    pub validate_certificate: bool,
    /// Interval of heartbeats sent by the client
    pub heartbeat_interval: NonZeroIggyDuration,
    /// The rack, or zone, of this client. With a rack, the fetches that store
    /// no offset and read no stored one go to an in-sync replica in that rack,
    /// and the sends without a key go to the partitions whose primary is in
    /// it. `poll_messages` and the reads of a consumer group stay on the
    /// primary. `None` reads and sends through the primaries.
    pub client_rack: Option<String>,
}

impl Default for QuicClientConfig {
    #[expect(clippy::unwrap_used, reason = "\"5s\" parses to a non-zero duration")]
    fn default() -> Self {
        Self {
            client_address: "127.0.0.1:0".to_string(),
            server_address: "127.0.0.1:8080".to_string(),
            server_name: "localhost".to_string(),
            auto_login: AutoLogin::Disabled,
            pending_operations: PendingOperationsConfig::default(),
            heartbeat_interval: NonZeroIggyDuration::from_str("5s").unwrap(),
            reconnection: QuicClientReconnectionConfig::default(),
            response_buffer_size: MAX_RECORD_REPLY_SIZE as u64,
            max_concurrent_bidi_streams: 10000,
            datagram_send_buffer_size: 100_000,
            initial_mtu: 1200,
            send_window: 100_000,
            receive_window: 100_000,
            keep_alive_interval: 5000,
            max_idle_timeout: 10000,
            validate_certificate: false,
            client_rack: None,
        }
    }
}

impl From<ConnectionString<QuicConnectionStringOptions>> for QuicClientConfig {
    fn from(connection_string: ConnectionString<QuicConnectionStringOptions>) -> Self {
        Self {
            client_address: "127.0.0.1:0".to_string(),
            server_address: connection_string.server_address().into(),
            server_name: "localhost".to_string(),
            auto_login: connection_string.auto_login().to_owned(),
            pending_operations: connection_string.options().pending_operations(),
            reconnection: connection_string.options().reconnection().to_owned(),
            response_buffer_size: connection_string.options().response_buffer_size(),
            max_concurrent_bidi_streams: connection_string.options().max_concurrent_bidi_streams(),
            datagram_send_buffer_size: connection_string.options().datagram_send_buffer_size(),
            initial_mtu: connection_string.options().initial_mtu(),
            send_window: connection_string.options().send_window(),
            receive_window: connection_string.options().receive_window(),
            keep_alive_interval: connection_string.options().keep_alive_interval(),
            max_idle_timeout: connection_string.options().max_idle_timeout(),
            validate_certificate: connection_string.options().validate_certificate(),
            heartbeat_interval: connection_string.options().heartbeat_interval(),
            client_rack: connection_string.options().client_rack().map(str::to_owned),
        }
    }
}
