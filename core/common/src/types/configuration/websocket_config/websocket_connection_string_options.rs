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

use crate::types::configuration::auth_config::connection_string_options::parse_client_rack;
use crate::{
    ConnectionStringOptions, IggyDuration, IggyError, NonZeroIggyDuration, PendingOperationsConfig,
    WebSocketClientReconnectionConfig,
};
use std::str::FromStr;

/// The options of a WebSocket connection string.
///
/// Each key sets the setting of the same name in `WebSocketClientConfig`, a
/// key that is not set keeps its default. `None` for a size or flag keeps the
/// default of `WebSocketConfig`.
#[derive(Debug, Clone)]
pub struct WebSocketConnectionStringOptions {
    pending_operations: PendingOperationsConfig,
    heartbeat_interval: NonZeroIggyDuration,
    reconnection: WebSocketClientReconnectionConfig,

    read_buffer_size: Option<usize>,
    write_buffer_size: Option<usize>,
    max_write_buffer_size: Option<usize>,
    max_message_size: Option<usize>,
    max_frame_size: Option<usize>,

    accept_unmasked_frames: Option<bool>,

    tls_enabled: bool,
    tls_domain: String,
    tls_ca_file: Option<String>,
    tls_validate_certificate: bool,
    client_rack: Option<String>,
}

impl WebSocketConnectionStringOptions {
    /// Limits of pending replicated mutations, keys `max_pending_operations` and
    /// `max_pending_operation_bytes`.
    #[must_use]
    pub const fn pending_operations(&self) -> PendingOperationsConfig {
        self.pending_operations
    }

    /// Interval between the heartbeats that the client sends to the server.
    #[must_use]
    pub const fn heartbeat_interval(&self) -> NonZeroIggyDuration {
        self.heartbeat_interval
    }

    /// Reconnection settings, keys `reconnection_max_retries`, `reconnection_interval`
    /// and `reestablish_after`.
    #[must_use]
    pub const fn reconnection(&self) -> &WebSocketClientReconnectionConfig {
        &self.reconnection
    }

    /// Read buffer size in bytes.
    #[must_use]
    pub const fn read_buffer_size(&self) -> Option<usize> {
        self.read_buffer_size
    }

    /// Write buffer size in bytes.
    #[must_use]
    pub const fn write_buffer_size(&self) -> Option<usize> {
        self.write_buffer_size
    }

    /// Most bytes the write buffer holds.
    #[must_use]
    pub const fn max_write_buffer_size(&self) -> Option<usize> {
        self.max_write_buffer_size
    }

    /// Largest message to accept, in bytes.
    #[must_use]
    pub const fn max_message_size(&self) -> Option<usize> {
        self.max_message_size
    }

    /// Largest frame to accept, in bytes.
    #[must_use]
    pub const fn max_frame_size(&self) -> Option<usize> {
        self.max_frame_size
    }

    /// Whether to accept frames that the server did not mask.
    #[must_use]
    pub const fn accept_unmasked_frames(&self) -> Option<bool> {
        self.accept_unmasked_frames
    }

    /// Whether the connection uses TLS, key `tls`.
    #[must_use]
    pub const fn tls_enabled(&self) -> bool {
        self.tls_enabled
    }

    /// TLS server name, empty to derive it from the server address.
    #[must_use]
    pub fn tls_domain(&self) -> &str {
        &self.tls_domain
    }

    /// Path of a CA certificate file to trust, `None` when not set.
    #[must_use]
    pub fn tls_ca_file(&self) -> Option<&str> {
        self.tls_ca_file.as_deref()
    }

    /// Whether to validate the server certificate.
    #[must_use]
    pub const fn tls_validate_certificate(&self) -> bool {
        self.tls_validate_certificate
    }

    /// The rack of the client, key `client_rack`, `None` when not set.
    #[must_use]
    pub fn client_rack(&self) -> Option<&str> {
        self.client_rack.as_deref()
    }
}

impl ConnectionStringOptions for WebSocketConnectionStringOptions {
    fn retries(&self) -> Option<u32> {
        self.reconnection.max_retries
    }

    fn heartbeat_interval(&self) -> NonZeroIggyDuration {
        self.heartbeat_interval
    }

    fn parse_options(options_str: &str) -> Result<Self, IggyError> {
        let mut parsed_options = Self::default();

        if options_str.is_empty() {
            return Ok(parsed_options);
        }

        for option in options_str.split('&') {
            let parts: Vec<&str> = option.split('=').collect();
            if parts.len() != 2 {
                return Err(IggyError::InvalidConnectionString);
            }

            parsed_options.apply_option(parts[0], parts[1])?;
        }
        Ok(parsed_options)
    }
}

impl WebSocketConnectionStringOptions {
    /// Sets the option `key` from its connection string text.
    fn apply_option(&mut self, key: &str, value: &str) -> Result<(), IggyError> {
        match key {
            "max_pending_operations" => {
                self.pending_operations.max_operations = value
                    .parse()
                    .map_err(|_| IggyError::InvalidConnectionString)?;
            }
            "max_pending_operation_bytes" => {
                self.pending_operations.max_bytes = value
                    .parse()
                    .map_err(|_| IggyError::InvalidConnectionString)?;
            }
            "client_rack" => self.client_rack = Some(parse_client_rack(value)?),
            "heartbeat_interval" => {
                self.heartbeat_interval = NonZeroIggyDuration::from_str(value)
                    .map_err(|_| IggyError::InvalidConnectionString)?;
            }
            "reconnection_max_retries" | "reconnection_retries" => {
                if key == "reconnection_retries" {
                    tracing::warn!(
                        "WebSocket connection string option `reconnection_retries` is deprecated; use `reconnection_max_retries` instead"
                    );
                }
                let retries = match value {
                    "unlimited" => None,
                    val => Some(
                        val.parse::<u32>()
                            .map_err(|_| IggyError::InvalidConnectionString)?,
                    ),
                };
                self.reconnection.max_retries = retries;
            }
            "reconnection_interval" => {
                self.reconnection.interval = NonZeroIggyDuration::from_str(value)
                    .map_err(|_| IggyError::InvalidConnectionString)?;
            }
            "reestablish_after" => {
                self.reconnection.reestablish_after = IggyDuration::from_str(value)
                    .map_err(|_| IggyError::InvalidConnectionString)?;
            }

            "read_buffer_size" => {
                let size = value
                    .parse::<usize>()
                    .map_err(|_| IggyError::InvalidConnectionString)?;
                self.read_buffer_size = Some(size);
            }
            "write_buffer_size" => {
                let size = value
                    .parse::<usize>()
                    .map_err(|_| IggyError::InvalidConnectionString)?;
                self.write_buffer_size = Some(size);
            }
            "max_write_buffer_size" => {
                let size = value
                    .parse::<usize>()
                    .map_err(|_| IggyError::InvalidConnectionString)?;
                self.max_write_buffer_size = Some(size);
            }
            "max_message_size" => {
                let size = value
                    .parse::<usize>()
                    .map_err(|_| IggyError::InvalidConnectionString)?;
                self.max_message_size = Some(size);
            }
            "max_frame_size" => {
                let size = value
                    .parse::<usize>()
                    .map_err(|_| IggyError::InvalidConnectionString)?;
                self.max_frame_size = Some(size);
            }

            "accept_unmasked_frames" => {
                let accept_unmasked_frames = value
                    .parse::<bool>()
                    .map_err(|_| IggyError::InvalidConnectionString)?;
                self.accept_unmasked_frames = Some(accept_unmasked_frames);
            }

            "tls" => {
                self.tls_enabled = value
                    .parse::<bool>()
                    .map_err(|_| IggyError::InvalidConnectionString)?;
            }
            "tls_domain" => {
                self.tls_domain = value.to_string();
            }
            "tls_ca_file" => {
                self.tls_ca_file = Some(value.to_string());
            }
            "tls_validate_certificate" => {
                self.tls_validate_certificate = value
                    .parse::<bool>()
                    .map_err(|_| IggyError::InvalidConnectionString)?;
            }

            _ => return Err(IggyError::InvalidConnectionString),
        }
        Ok(())
    }
}

impl Default for WebSocketConnectionStringOptions {
    #[expect(clippy::unwrap_used, reason = "\"5s\" parses to a non-zero duration")]
    fn default() -> Self {
        Self {
            pending_operations: PendingOperationsConfig::default(),
            heartbeat_interval: NonZeroIggyDuration::from_str("5s").unwrap(),
            reconnection: WebSocketClientReconnectionConfig::default(),
            read_buffer_size: None,
            write_buffer_size: None,
            max_write_buffer_size: None,
            max_message_size: None,
            max_frame_size: None,
            accept_unmasked_frames: None,
            tls_enabled: false,
            tls_domain: String::new(),
            tls_ca_file: None,
            tls_validate_certificate: false,
            client_rack: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn given_a_client_rack_when_parsing_should_keep_it_and_refuse_an_empty_one() {
        let options =
            WebSocketConnectionStringOptions::parse_options("client_rack=zone-a").unwrap();
        assert_eq!(options.client_rack(), Some("zone-a"));
        assert_eq!(
            WebSocketConnectionStringOptions::default().client_rack(),
            None
        );
        assert!(WebSocketConnectionStringOptions::parse_options("client_rack=").is_err());
        // The server refuses a blank node rack, so a blank rack could match no
        // node.
        assert!(WebSocketConnectionStringOptions::parse_options("client_rack=   ").is_err());
    }

    #[test]
    fn given_valid_retry_options_when_parsing_should_use_the_last_value() {
        for (query, expected) in [
            ("", None),
            ("reconnection_max_retries=5", Some(5)),
            ("reconnection_retries=5", Some(5)),
            ("reconnection_retries=3&reconnection_max_retries=8", Some(8)),
            ("reconnection_max_retries=8&reconnection_retries=3", Some(3)),
            (
                "reconnection_max_retries=1&reconnection_max_retries=2",
                Some(2),
            ),
            ("reconnection_retries=1&reconnection_retries=2", Some(2)),
            (
                "reconnection_retries=3&reconnection_max_retries=8&reconnection_retries=unlimited",
                None,
            ),
            ("reconnection_max_retries=0", Some(0)),
            ("reconnection_max_retries=4294967295", Some(u32::MAX)),
        ] {
            let options = WebSocketConnectionStringOptions::parse_options(query).unwrap();
            assert_eq!(options.retries(), expected, "{query}");
        }
    }

    #[test]
    fn given_an_invalid_retry_occurrence_when_parsing_should_reject_the_query() {
        for query in [
            "reconnection_max_retries=invalid",
            "reconnection_retries=-1",
            "reconnection_max_retries=4294967296",
            "reconnection_max_retries=",
            "reconnection_max_retries= 5",
            "reconnection_retries=invalid&reconnection_max_retries=5",
            "reconnection_max_retries=5&reconnection_retries=invalid",
        ] {
            assert_eq!(
                WebSocketConnectionStringOptions::parse_options(query).unwrap_err(),
                IggyError::InvalidConnectionString,
                "{query}"
            );
        }
    }

    #[test]
    fn given_cooldown_options_when_parsing_should_preserve_duration_rules() {
        for (query, expected) in [
            ("", Duration::from_secs(5)),
            ("reestablish_after=500ms", Duration::from_millis(500)),
            ("reestablish_after=0", Duration::ZERO),
        ] {
            let options = WebSocketConnectionStringOptions::parse_options(query).unwrap();
            assert_eq!(
                options.reconnection().reestablish_after.get_duration(),
                expected
            );
        }
        for query in [
            "reestablish_after=500",
            "reestablish_after=invalid",
            "reestablish_after=",
        ] {
            assert_eq!(
                WebSocketConnectionStringOptions::parse_options(query).unwrap_err(),
                IggyError::InvalidConnectionString,
                "{query}"
            );
        }
    }

    #[test]
    fn given_tls_validation_options_when_parsing_should_accept_exact_booleans() {
        for (query, expected) in [
            ("", false),
            ("tls_validate_certificate=true", true),
            ("tls_validate_certificate=false", false),
        ] {
            let options = WebSocketConnectionStringOptions::parse_options(query).unwrap();
            assert_eq!(options.tls_validate_certificate(), expected);
        }
        for value in [
            concat!("tu", "re"),
            "yes",
            "1",
            "TRUE",
            "",
            "invalid",
            "true ",
            "%74rue",
        ] {
            let query = format!("tls_validate_certificate={value}");
            assert_eq!(
                WebSocketConnectionStringOptions::parse_options(&query).unwrap_err(),
                IggyError::InvalidConnectionString,
                "{query}"
            );
        }
        assert_eq!(
            WebSocketConnectionStringOptions::parse_options(
                "tls_validate_certificate=invalid&tls_validate_certificate=true"
            )
            .unwrap_err(),
            IggyError::InvalidConnectionString,
        );
    }

    #[test]
    fn accept_unmasked_frames_accepts_only_exact_booleans() {
        for (value, expected) in [("true", true), ("false", false)] {
            let query = format!("accept_unmasked_frames={value}");
            let options = WebSocketConnectionStringOptions::parse_options(&query).unwrap();
            assert_eq!(options.accept_unmasked_frames(), Some(expected));
        }
        for value in ["1", "TRUE", ""] {
            let query = format!("accept_unmasked_frames={value}");
            assert!(matches!(
                WebSocketConnectionStringOptions::parse_options(&query),
                Err(IggyError::InvalidConnectionString)
            ));
        }
    }
}
