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
use crate::types::configuration::websocket_config::websocket_connection_string_options::WebSocketConnectionStringOptions;
use crate::{
    AutoLogin, NonZeroIggyDuration, PendingOperationsConfig, WebSocketClientReconnectionConfig,
};
use iggy_binary_protocol::MAX_RECORD_REPLY_SIZE;
use std::fmt::{Display, Formatter};
use std::str::FromStr;
use tungstenite::protocol::WebSocketConfig as TungsteniteConfig;

/// Configuration for the WebSocket client.
#[derive(Debug, Clone)]
pub struct WebSocketClientConfig {
    /// The address of the Iggy server, or the addresses of several nodes of one cluster separated by
    /// commas. The client signs in on the first node that answers. While another node follows, it
    /// waits at most 5 s for a sign-in that a node accepted the connection for.
    pub server_address: String,
    /// Whether to automatically login user after establishing connection.
    pub auto_login: AutoLogin,
    /// Shared limits across this client's mutation lanes.
    pub pending_operations: PendingOperationsConfig,
    /// Whether to automatically reconnect when disconnected.
    pub reconnection: WebSocketClientReconnectionConfig,
    /// Interval of heartbeats sent by the client
    pub heartbeat_interval: NonZeroIggyDuration,
    /// WebSocket-specific configuration.
    pub ws_config: WebSocketConfig,
    /// Whether tls is enabled
    pub tls_enabled: bool,
    /// The domain to use for TLS
    pub tls_domain: String,
    /// The path to the CA file for TLS
    pub tls_ca_file: Option<String>,
    /// Whether to validate the TLS certificate
    pub tls_validate_certificate: bool,
    /// The rack, or zone, of this client. With a rack, the fetches that store
    /// no offset and read no stored one go to an in-sync replica in that rack,
    /// and the sends without a key go to the partitions whose primary is in
    /// it. `poll_messages` and the reads of a consumer group stay on the
    /// primary. `None` reads and sends through the primaries.
    pub client_rack: Option<String>,
}

/// WebSocket-specific configuration that maps to tungstenite options.
/// Uses same structure as server-side `WebSocketConfig` but for client.
#[derive(Debug, Clone)]
pub struct WebSocketConfig {
    /// Read buffer size.
    pub read_buffer_size: Option<usize>,
    /// Write buffer size.
    pub write_buffer_size: Option<usize>,
    /// Maximum write buffer size.
    pub max_write_buffer_size: Option<usize>,
    /// Maximum message size, or `None` for no limit. Defaults to the larger of
    /// tungstenite's own limit and a reply that holds the largest message, so
    /// `None` always means the limit was lifted deliberately.
    pub max_message_size: Option<usize>,
    /// Maximum frame size, or `None` for no limit. The server sends each reply as
    /// one frame, so it defaults to the larger of tungstenite's own limit and a
    /// reply that holds the largest message. `None` always means the limit was
    /// lifted deliberately.
    pub max_frame_size: Option<usize>,
    /// Accept unmasked frames (client should typically keep as false).
    pub accept_unmasked_frames: bool,
}

impl Default for WebSocketClientConfig {
    #[expect(clippy::unwrap_used, reason = "\"5s\" parses to a non-zero duration")]
    fn default() -> Self {
        Self {
            server_address: "127.0.0.1:8092".to_string(),
            auto_login: AutoLogin::Disabled,
            pending_operations: PendingOperationsConfig::default(),
            reconnection: WebSocketClientReconnectionConfig::default(),
            heartbeat_interval: NonZeroIggyDuration::from_str("5s").unwrap(),
            ws_config: WebSocketConfig::default(),
            tls_enabled: false,
            tls_domain: "localhost".to_string(),
            tls_ca_file: None,
            tls_validate_certificate: false,
            client_rack: None,
        }
    }
}

impl Default for WebSocketConfig {
    fn default() -> Self {
        // Use tungstenite defaults
        let tungstenite_config = TungsteniteConfig::default();
        Self {
            read_buffer_size: Some(tungstenite_config.read_buffer_size),
            write_buffer_size: Some(tungstenite_config.write_buffer_size),
            max_write_buffer_size: Some(tungstenite_config.max_write_buffer_size),
            max_message_size: tungstenite_config
                .max_message_size
                .map(|size| size.max(MAX_RECORD_REPLY_SIZE)),
            max_frame_size: tungstenite_config
                .max_frame_size
                .map(|size| size.max(MAX_RECORD_REPLY_SIZE)),
            accept_unmasked_frames: false,
        }
    }
}

impl WebSocketConfig {
    /// Convert to tungstenite `WebSocketConfig` so we can use tungstenite defaults
    #[must_use]
    pub fn to_tungstenite_config(&self) -> TungsteniteConfig {
        let mut config = TungsteniteConfig::default();

        if let Some(read_buf_size) = self.read_buffer_size {
            config = config.read_buffer_size(read_buf_size);
        }

        if let Some(write_buf_size) = self.write_buffer_size {
            config = config.write_buffer_size(write_buf_size);
        }

        if let Some(max_write_buf_size) = self.max_write_buffer_size {
            config = config.max_write_buffer_size(max_write_buf_size);
        }

        // Set unconditionally, unlike the buffer sizes above: `None` here means
        // "no limit", not "unset". `Default` seeds both from tungstenite's own
        // values, so a `None` can only come from a caller that asked for the
        // limit to be lifted, and skipping the setter would silently leave
        // tungstenite's default in force instead.
        config = config.max_message_size(self.max_message_size);
        config = config.max_frame_size(self.max_frame_size);

        config = config.accept_unmasked_frames(self.accept_unmasked_frames);

        config
    }
}

impl From<ConnectionString<WebSocketConnectionStringOptions>> for WebSocketClientConfig {
    fn from(connection_string: ConnectionString<WebSocketConnectionStringOptions>) -> Self {
        let options = connection_string.options();

        let mut ws_config = WebSocketConfig::default();

        // Apply connection string options to WebSocket config
        if let Some(read_buf_size) = options.read_buffer_size() {
            ws_config.read_buffer_size = Some(read_buf_size);
        }
        if let Some(write_buf_size) = options.write_buffer_size() {
            ws_config.write_buffer_size = Some(write_buf_size);
        }
        if let Some(max_write_buf_size) = options.max_write_buffer_size() {
            ws_config.max_write_buffer_size = Some(max_write_buf_size);
        }
        if let Some(max_msg_size) = options.max_message_size() {
            ws_config.max_message_size = Some(max_msg_size);
        }
        if let Some(max_frame_size) = options.max_frame_size() {
            ws_config.max_frame_size = Some(max_frame_size);
        }
        if let Some(accept_unmasked) = options.accept_unmasked_frames() {
            ws_config.accept_unmasked_frames = accept_unmasked;
        }

        Self {
            server_address: connection_string.server_address().into(),
            auto_login: connection_string.auto_login().to_owned(),
            pending_operations: connection_string.options().pending_operations(),
            reconnection: connection_string.options().reconnection().to_owned(),
            heartbeat_interval: connection_string.options().heartbeat_interval(),
            ws_config,
            tls_enabled: options.tls_enabled(),
            tls_domain: options.tls_domain().into(),
            tls_ca_file: options.tls_ca_file().map(std::string::ToString::to_string),
            tls_validate_certificate: options.tls_validate_certificate(),
            client_rack: options.client_rack().map(str::to_owned),
        }
    }
}

impl Display for WebSocketClientConfig {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{{ server_address: {}, reconnection: {}, heartbeat_interval: {}, ws_config: {} }}",
            self.server_address, self.reconnection, self.heartbeat_interval, self.ws_config
        )
    }
}

impl Display for WebSocketConfig {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{{ read_buffer_size: {:?}, write_buffer_size: {:?}, max_write_buffer_size: {:?}, max_message_size: {:?}, max_frame_size: {:?}, accept_unmasked_frames: {} }}",
            self.read_buffer_size,
            self.write_buffer_size,
            self.max_write_buffer_size,
            self.max_message_size,
            self.max_frame_size,
            self.accept_unmasked_frames
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_no_size_limits_when_defaulted_should_hold_the_largest_record_reply() {
        let config = WebSocketConfig::default();
        let tungstenite = TungsteniteConfig::default();

        assert_eq!(
            config.max_message_size,
            tungstenite
                .max_message_size
                .map(|size| size.max(MAX_RECORD_REPLY_SIZE))
        );
        assert_eq!(config.max_frame_size, Some(MAX_RECORD_REPLY_SIZE));
    }

    #[test]
    fn none_size_limits_should_reach_tungstenite_as_no_limit() {
        let config = WebSocketConfig {
            max_message_size: None,
            max_frame_size: None,
            ..Default::default()
        };

        let tungstenite = config.to_tungstenite_config();

        assert_eq!(tungstenite.max_message_size, None);
        assert_eq!(tungstenite.max_frame_size, None);
    }

    #[test]
    fn default_size_limits_should_reach_tungstenite_unchanged() {
        let config = WebSocketConfig::default();
        let tungstenite = config.to_tungstenite_config();

        assert_eq!(tungstenite.max_message_size, config.max_message_size);
        assert_eq!(tungstenite.max_frame_size, config.max_frame_size);
    }

    #[test]
    fn explicit_size_limits_should_reach_tungstenite_unchanged() {
        let config = WebSocketConfig {
            max_message_size: Some(1024),
            max_frame_size: Some(512),
            ..Default::default()
        };

        let tungstenite = config.to_tungstenite_config();

        assert_eq!(tungstenite.max_message_size, Some(1024));
        assert_eq!(tungstenite.max_frame_size, Some(512));
    }
}
