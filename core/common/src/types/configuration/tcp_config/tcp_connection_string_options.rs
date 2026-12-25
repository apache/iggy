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
    TcpClientReconnectionConfig,
};
use std::str::FromStr;

/// The options of a TCP connection string. Each key sets the setting of the
/// same name in `TcpClientConfig`, a key that is not set keeps its default.
#[derive(Debug)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "a public struct of a published crate, each bool is one key of the connection \
              string"
)]
pub struct TcpConnectionStringOptions {
    pending_operations: PendingOperationsConfig,
    tls_enabled: bool,
    tls_domain: String,
    tls_ca_file: Option<String>,
    tls_validate_certificate: bool,
    reconnection: TcpClientReconnectionConfig,
    heartbeat_interval: NonZeroIggyDuration,
    nodelay: bool,
    ipc_enabled: bool,
    client_rack: Option<String>,
}

impl TcpConnectionStringOptions {
    /// Limits of pending replicated mutations, keys `max_pending_operations` and
    /// `max_pending_operation_bytes`.
    #[must_use]
    pub const fn pending_operations(&self) -> PendingOperationsConfig {
        self.pending_operations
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
    pub const fn tls_ca_file(&self) -> &Option<String> {
        &self.tls_ca_file
    }

    /// Whether to validate the server certificate.
    #[must_use]
    pub const fn tls_validate_certificate(&self) -> bool {
        self.tls_validate_certificate
    }

    /// Reconnection settings, keys `reconnection_max_retries`, `reconnection_interval`
    /// and `reestablish_after`.
    #[must_use]
    pub const fn reconnection(&self) -> &TcpClientReconnectionConfig {
        &self.reconnection
    }

    /// Whether to set `TCP_NODELAY` on the socket.
    #[must_use]
    pub const fn nodelay(&self) -> bool {
        self.nodelay
    }

    /// Whether the string asks for the shared memory link, with `ipc=true`.
    #[must_use]
    pub const fn ipc_enabled(&self) -> bool {
        self.ipc_enabled
    }

    /// The rack of the client, key `client_rack`, `None` when not set.
    #[must_use]
    pub fn client_rack(&self) -> Option<&str> {
        self.client_rack.as_deref()
    }
}

impl ConnectionStringOptions for TcpConnectionStringOptions {
    fn retries(&self) -> Option<u32> {
        self.reconnection.max_retries
    }

    fn heartbeat_interval(&self) -> NonZeroIggyDuration {
        self.heartbeat_interval
    }

    fn parse_options(options: &str) -> Result<Self, IggyError> {
        let mut parsed_options = Self::default();
        for option in options.split('&') {
            let option_parts = option.split('=').collect::<Vec<&str>>();
            if option_parts.len() != 2 {
                return Err(IggyError::InvalidConnectionString);
            }
            parsed_options.apply_option(option_parts[0], option_parts[1])?;
        }
        Ok(parsed_options)
    }
}

impl TcpConnectionStringOptions {
    /// Options with the given settings, certificate validation on and the
    /// default pending operation limits.
    #[must_use]
    pub fn new(
        tls_enabled: bool,
        tls_domain: String,
        tls_ca_file: Option<String>,
        reconnection: TcpClientReconnectionConfig,
        heartbeat_interval: NonZeroIggyDuration,
        nodelay: bool,
    ) -> Self {
        Self {
            pending_operations: PendingOperationsConfig::default(),
            tls_enabled,
            tls_domain,
            tls_ca_file,
            tls_validate_certificate: true,
            reconnection,
            heartbeat_interval,
            nodelay,
            ipc_enabled: false,
            client_rack: None,
        }
    }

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
            "reconnection_max_retries" => {
                self.reconnection.max_retries = match value {
                    "unlimited" => None,
                    _ => Some(
                        value
                            .parse()
                            .map_err(|_| IggyError::InvalidConnectionString)?,
                    ),
                };
            }
            "reconnection_retries" => {
                tracing::warn!(
                    "TCP connection string option `reconnection_retries` is deprecated; use `reconnection_max_retries` instead"
                );
                self.reconnection.max_retries = match value {
                    "unlimited" => None,
                    _ => Some(
                        value
                            .parse()
                            .map_err(|_| IggyError::InvalidConnectionString)?,
                    ),
                };
            }
            "reconnection_interval" => {
                self.reconnection.interval = NonZeroIggyDuration::from_str(value)
                    .map_err(|_| IggyError::InvalidConnectionString)?;
            }
            "reestablish_after" => {
                self.reconnection.reestablish_after = IggyDuration::from_str(value)
                    .map_err(|_| IggyError::InvalidConnectionString)?;
            }
            "client_rack" => self.client_rack = Some(parse_client_rack(value)?),
            "heartbeat_interval" => {
                self.heartbeat_interval = NonZeroIggyDuration::from_str(value)
                    .map_err(|_| IggyError::InvalidConnectionString)?;
            }
            "nodelay" => {
                self.nodelay = value
                    .parse::<bool>()
                    .map_err(|_| IggyError::InvalidConnectionString)?;
            }
            "ipc" => {
                self.ipc_enabled = value
                    .parse::<bool>()
                    .map_err(|_| IggyError::InvalidConnectionString)?;
            }
            _ => {
                return Err(IggyError::InvalidConnectionString);
            }
        }
        Ok(())
    }
}

impl Default for TcpConnectionStringOptions {
    #[expect(clippy::unwrap_used, reason = "\"5s\" parses to a non-zero duration")]
    fn default() -> Self {
        Self {
            pending_operations: PendingOperationsConfig::default(),
            tls_enabled: false,
            tls_domain: String::new(),
            tls_ca_file: None,
            tls_validate_certificate: true,
            reconnection: TcpClientReconnectionConfig::default(),
            heartbeat_interval: NonZeroIggyDuration::from_str("5s").unwrap(),
            nodelay: false,
            ipc_enabled: false,
            client_rack: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::TcpClientConfig;
    use crate::types::configuration::auth_config::connection_string::ConnectionString;

    fn client_config(options: &str) -> Result<TcpClientConfig, IggyError> {
        let suffix = if options.is_empty() {
            String::new()
        } else {
            format!("?{options}")
        };
        let value = format!("iggy+tcp://user:secret@localhost:8090{suffix}");
        ConnectionString::<TcpConnectionStringOptions>::new(&value).map(TcpClientConfig::from)
    }

    #[test]
    fn should_accept_canonical_and_deprecated_retry_options_in_order() {
        for (options, expected) in [
            ("reconnection_max_retries=5", Some(5)),
            ("reconnection_retries=5", Some(5)),
            ("reconnection_retries=3&reconnection_max_retries=7", Some(7)),
            ("reconnection_max_retries=7&reconnection_retries=3", Some(3)),
            (
                "reconnection_max_retries=1&reconnection_max_retries=9",
                Some(9),
            ),
            ("reconnection_retries=1&reconnection_retries=2", Some(2)),
            ("reconnection_max_retries=unlimited", None),
            ("reconnection_retries=unlimited", None),
            ("reconnection_max_retries=0", Some(0)),
        ] {
            assert_eq!(
                client_config(options).unwrap().reconnection.max_retries,
                expected,
                "{options}"
            );
        }
        assert_eq!(client_config("").unwrap().reconnection.max_retries, None);
    }

    #[test]
    fn should_preserve_retry_number_validation() {
        for key in ["reconnection_max_retries", "reconnection_retries"] {
            for value in ["abc", "-1", "4294967296", ""] {
                let options = format!("{key}={value}");
                assert!(
                    matches!(
                        client_config(&options),
                        Err(IggyError::InvalidConnectionString)
                    ),
                    "{options}"
                );
            }
        }
    }

    #[test]
    fn should_propagate_tls_certificate_validation_to_tcp_client_config() {
        assert!(TcpConnectionStringOptions::default().tls_validate_certificate());
        assert!(TcpClientConfig::default().tls_validate_certificate);
        assert!(client_config("").unwrap().tls_validate_certificate);
        assert!(client_config("tls=true").unwrap().tls_validate_certificate);
        assert!(
            client_config("tls=true&tls_validate_certificate=true")
                .unwrap()
                .tls_validate_certificate
        );
        assert!(
            !client_config("tls=true&tls_validate_certificate=false")
                .unwrap()
                .tls_validate_certificate
        );
        assert!(
            client_config("tls_validate_certificate=false&tls_validate_certificate=true")
                .unwrap()
                .tls_validate_certificate
        );
        assert!(
            !client_config("tls_validate_certificate=true&tls_validate_certificate=false")
                .unwrap()
                .tls_validate_certificate
        );
    }

    #[test]
    fn should_reject_invalid_tls_certificate_validation_values() {
        for value in [
            concat!("tu", "re"),
            "yes",
            "1",
            "",
            "TRUE",
            "False",
            "0",
            " true",
        ] {
            let options = format!("tls_validate_certificate={value}");
            assert!(
                matches!(
                    client_config(&options),
                    Err(IggyError::InvalidConnectionString)
                ),
                "{options}"
            );
        }
    }

    #[test]
    fn should_reject_invalid_retry_occurrences_before_overrides() {
        for first in ["reconnection_max_retries", "reconnection_retries"] {
            for last in ["reconnection_max_retries", "reconnection_retries"] {
                for value in ["abc", "-1", "4294967296", ""] {
                    let options = format!("{first}={value}&{last}=3");
                    assert!(
                        matches!(
                            client_config(&options),
                            Err(IggyError::InvalidConnectionString)
                        ),
                        "{options}"
                    );
                }
            }
        }
    }

    #[test]
    fn should_reject_invalid_tls_enabling_values_before_overrides() {
        for key in ["tls", "tls_validate_certificate"] {
            for value in [
                concat!("tu", "re"),
                "invalid",
                "yes",
                "1",
                "",
                "TRUE",
                "False",
                "0",
                "%74rue",
                "%ZZ",
            ] {
                for suffix in [
                    String::new(),
                    format!("&{key}=true"),
                    format!("&{key}=false"),
                ] {
                    let options = format!("{key}={value}{suffix}");
                    assert!(
                        matches!(
                            client_config(&options),
                            Err(IggyError::InvalidConnectionString)
                        ),
                        "{options}"
                    );
                }
            }
            assert!(matches!(
                client_config(&format!("{key}=true&&{key}=false")),
                Err(IggyError::InvalidConnectionString)
            ));
        }
        for (options, expected) in [
            ("tls=true", true),
            ("tls=false", false),
            ("tls=false&tls=true", true),
            ("tls=true&tls=false", false),
        ] {
            assert_eq!(client_config(options).unwrap().tls_enabled, expected);
        }
        assert!(client_config("tls_enabled=true").is_err());
    }

    #[test]
    fn should_validate_each_duration_occurrence_and_preserve_units() {
        for key in [
            "reestablish_after",
            "reconnection_interval",
            "heartbeat_interval",
        ] {
            for value in ["invalid", "500", "", "18446744073709551616s"] {
                let options = format!("{key}={value}&{key}=1s");
                assert!(
                    matches!(
                        client_config(&options),
                        Err(IggyError::InvalidConnectionString)
                    ),
                    "{options}"
                );
            }
        }
        for value in ["0", "unlimited", "disabled", "none", "500ms", "2s", "1m"] {
            assert_eq!(
                client_config(&format!("reestablish_after={value}"))
                    .unwrap()
                    .reconnection
                    .reestablish_after,
                value.parse::<IggyDuration>().unwrap()
            );
        }
        let config = client_config("reestablish_after=1s&reestablish_after=750ms&reconnection_interval=2s&heartbeat_interval=3s").unwrap();
        assert_eq!(
            config.reconnection.reestablish_after,
            "750ms".parse().unwrap()
        );
        assert_eq!(config.reconnection.interval, "2s".parse().unwrap());
        assert_eq!(config.heartbeat_interval, "3s".parse().unwrap());
    }

    #[test]
    fn should_preserve_existing_constructor_and_builder_defaults() {
        let options = TcpConnectionStringOptions::new(
            false,
            String::new(),
            None,
            TcpClientReconnectionConfig::default(),
            "5s".parse().unwrap(),
            false,
        );
        assert!(options.tls_validate_certificate());
        assert!(!options.tls_enabled());
        assert_eq!(options.tls_domain(), "");
        assert!(options.tls_ca_file().is_none());
        let config = crate::TcpClientConfigBuilder::new()
            .with_tls_enabled(true)
            .with_tls_validate_certificate(false)
            .with_tls_domain("localhost".into())
            .with_tls_ca_file("ca.pem".into())
            .with_reconnection_max_retries(Some(2))
            .build()
            .unwrap();
        assert!(config.tls_enabled);
        assert!(!config.tls_validate_certificate);
        assert_eq!(config.tls_domain, "localhost");
        assert_eq!(config.tls_ca_file.as_deref(), Some("ca.pem"));
        assert_eq!(config.reconnection.max_retries, Some(2));
    }

    #[test]
    fn nodelay_accepts_only_exact_booleans() {
        for (value, expected) in [("true", true), ("false", false)] {
            let query = format!("nodelay={value}");
            let options = TcpConnectionStringOptions::parse_options(&query).unwrap();
            assert_eq!(options.nodelay(), expected);
        }
        for value in ["1", "TRUE", ""] {
            let query = format!("nodelay={value}");
            assert!(matches!(
                TcpConnectionStringOptions::parse_options(&query),
                Err(IggyError::InvalidConnectionString)
            ));
        }
    }

    #[test]
    fn should_leave_ipc_off_by_default() {
        assert!(!TcpConnectionStringOptions::default().ipc_enabled());
        assert!(!TcpClientConfig::default().ipc_enabled);
        for options in ["", "nodelay=true"] {
            let config = client_config(options).unwrap();
            assert!(!config.ipc_enabled, "{options}");
        }
    }

    #[test]
    fn should_propagate_ipc_to_tcp_client_config() {
        assert!(client_config("ipc=true").unwrap().ipc_enabled);
        assert!(!client_config("ipc=true&ipc=false").unwrap().ipc_enabled);
    }

    #[test]
    fn should_reject_invalid_ipc_values() {
        for value in ["1", "TRUE", "", "yes", " true"] {
            for suffix in ["", "&ipc=true"] {
                let options = format!("ipc={value}{suffix}");
                assert!(
                    matches!(
                        client_config(&options),
                        Err(IggyError::InvalidConnectionString)
                    ),
                    "{options}"
                );
            }
        }
        assert!(client_config("ipc_enabled=true").is_err());
    }

    #[test]
    fn given_a_client_rack_when_parsing_should_propagate_it_and_refuse_an_empty_one() {
        assert_eq!(TcpClientConfig::default().client_rack, None);
        assert_eq!(client_config("").unwrap().client_rack, None);
        assert_eq!(
            client_config("client_rack=zone-a")
                .unwrap()
                .client_rack
                .as_deref(),
            Some("zone-a")
        );
        assert!(matches!(
            client_config("client_rack="),
            Err(IggyError::InvalidConnectionString)
        ));
        // The server refuses a blank node rack, so a blank rack could match no
        // node.
        assert!(matches!(
            client_config("client_rack=   "),
            Err(IggyError::InvalidConnectionString)
        ));
    }
}
