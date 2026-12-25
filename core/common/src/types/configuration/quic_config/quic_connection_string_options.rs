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
    QuicClientReconnectionConfig,
};
use iggy_binary_protocol::MAX_RECORD_REPLY_SIZE;
use std::str::FromStr;
use tracing::warn;

/// The options of a QUIC connection string. Each key sets the setting of the
/// same name in `QuicClientConfig`, a key that is not set keeps its default.
#[derive(Debug)]
pub struct QuicConnectionStringOptions {
    pending_operations: PendingOperationsConfig,
    reconnection: QuicClientReconnectionConfig,
    response_buffer_size: u64,
    max_concurrent_bidi_streams: u64,
    datagram_send_buffer_size: u64,
    initial_mtu: u16,
    send_window: u64,
    receive_window: u64,
    keep_alive_interval: u64,
    max_idle_timeout: u64,
    validate_certificate: bool,
    heartbeat_interval: NonZeroIggyDuration,
    client_rack: Option<String>,
}

impl QuicConnectionStringOptions {
    /// Limits of pending replicated mutations, keys `max_pending_operations` and
    /// `max_pending_operation_bytes`.
    #[must_use]
    pub const fn pending_operations(&self) -> PendingOperationsConfig {
        self.pending_operations
    }

    /// Reconnection settings, keys `reconnection_max_retries`, `reconnection_interval`
    /// and `reestablish_after`.
    #[must_use]
    pub const fn reconnection(&self) -> &QuicClientReconnectionConfig {
        &self.reconnection
    }

    /// Size of the response buffer in bytes.
    #[must_use]
    pub const fn response_buffer_size(&self) -> u64 {
        self.response_buffer_size
    }

    /// Most bidirectional QUIC streams open at once.
    #[must_use]
    pub const fn max_concurrent_bidi_streams(&self) -> u64 {
        self.max_concurrent_bidi_streams
    }

    /// Size of the datagram send buffer in bytes.
    #[must_use]
    pub const fn datagram_send_buffer_size(&self) -> u64 {
        self.datagram_send_buffer_size
    }

    /// Initial MTU in bytes.
    #[must_use]
    pub const fn initial_mtu(&self) -> u16 {
        self.initial_mtu
    }

    /// QUIC send window in bytes.
    #[must_use]
    pub const fn send_window(&self) -> u64 {
        self.send_window
    }

    /// QUIC receive window in bytes.
    #[must_use]
    pub const fn receive_window(&self) -> u64 {
        self.receive_window
    }

    /// Keep alive interval in milliseconds, 0 to keep the QUIC library default.
    #[must_use]
    pub const fn keep_alive_interval(&self) -> u64 {
        self.keep_alive_interval
    }

    /// Idle timeout in milliseconds, 0 to keep the QUIC library default.
    #[must_use]
    pub const fn max_idle_timeout(&self) -> u64 {
        self.max_idle_timeout
    }

    /// Whether to validate the server certificate, key `tls_validate_certificate`.
    #[must_use]
    pub const fn validate_certificate(&self) -> bool {
        self.validate_certificate
    }

    /// The rack of the client, key `client_rack`, `None` when not set.
    #[must_use]
    pub fn client_rack(&self) -> Option<&str> {
        self.client_rack.as_deref()
    }
}

impl ConnectionStringOptions for QuicConnectionStringOptions {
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

impl QuicConnectionStringOptions {
    /// Options with every transport setting given and the default pending
    /// operation limits.
    #[expect(
        clippy::too_many_arguments,
        reason = "a public signature of a published crate"
    )]
    #[must_use]
    pub fn new(
        reconnection: QuicClientReconnectionConfig,
        response_buffer_size: u64,
        max_concurrent_bidi_streams: u64,
        datagram_send_buffer_size: u64,
        initial_mtu: u16,
        send_window: u64,
        receive_window: u64,
        keep_alive_interval: u64,
        max_idle_timeout: u64,
        validate_certificate: bool,
        heartbeat_interval: NonZeroIggyDuration,
    ) -> Self {
        Self {
            pending_operations: PendingOperationsConfig::default(),
            reconnection,
            response_buffer_size,
            max_concurrent_bidi_streams,
            datagram_send_buffer_size,
            initial_mtu,
            send_window,
            receive_window,
            keep_alive_interval,
            max_idle_timeout,
            validate_certificate,
            heartbeat_interval,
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
            "response_buffer_size" => {
                self.response_buffer_size = value
                    .parse()
                    .map_err(|_| IggyError::InvalidConnectionString)?;
            }
            "max_concurrent_bidi_streams" => {
                self.max_concurrent_bidi_streams = value
                    .parse()
                    .map_err(|_| IggyError::InvalidConnectionString)?;
            }
            "datagram_send_buffer_size" => {
                self.datagram_send_buffer_size = value
                    .parse()
                    .map_err(|_| IggyError::InvalidConnectionString)?;
            }
            "initial_mtu" => {
                self.initial_mtu = value
                    .parse()
                    .map_err(|_| IggyError::InvalidConnectionString)?;
            }
            "send_window" => {
                self.send_window = value
                    .parse()
                    .map_err(|_| IggyError::InvalidConnectionString)?;
            }
            "receive_window" => {
                self.receive_window = value
                    .parse()
                    .map_err(|_| IggyError::InvalidConnectionString)?;
            }
            "keep_alive_interval" => {
                self.keep_alive_interval = value
                    .parse()
                    .map_err(|_| IggyError::InvalidConnectionString)?;
            }
            "max_idle_timeout" => {
                self.max_idle_timeout = value
                    .parse()
                    .map_err(|_| IggyError::InvalidConnectionString)?;
            }
            "tls_validate_certificate" => {
                self.validate_certificate =
                    bool::from_str(value).map_err(|_| IggyError::InvalidConnectionString)?;
            }
            "validate_certificate" => {
                warn!(
                    "QUIC connection string option `validate_certificate` is deprecated; use `tls_validate_certificate` instead"
                );
                self.validate_certificate =
                    bool::from_str(value).map_err(|_| IggyError::InvalidConnectionString)?;
            }
            "client_rack" => self.client_rack = Some(parse_client_rack(value)?),
            "heartbeat_interval" => {
                self.heartbeat_interval = NonZeroIggyDuration::from_str(value)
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
            "reconnection_interval" => {
                self.reconnection.interval = NonZeroIggyDuration::from_str(value)
                    .map_err(|_| IggyError::InvalidConnectionString)?;
            }
            "reestablish_after" => {
                self.reconnection.reestablish_after = IggyDuration::from_str(value)
                    .map_err(|_| IggyError::InvalidConnectionString)?;
            }
            "reconnection_reestablish_after" => {
                warn!(
                    "QUIC connection string option `reconnection_reestablish_after` is deprecated; use `reestablish_after` instead"
                );
                self.reconnection.reestablish_after = IggyDuration::from_str(value)
                    .map_err(|_| IggyError::InvalidConnectionString)?;
            }
            _ => {
                return Err(IggyError::InvalidConnectionString);
            }
        }
        Ok(())
    }
}

impl Default for QuicConnectionStringOptions {
    #[expect(clippy::unwrap_used, reason = "\"5s\" parses to a non-zero duration")]
    fn default() -> Self {
        Self {
            pending_operations: PendingOperationsConfig::default(),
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
            heartbeat_interval: NonZeroIggyDuration::from_str("5s").unwrap(),
            client_rack: None,
        }
    }
}

#[cfg(test)]
#[expect(
    clippy::shadow_unrelated,
    reason = "each step of a test rebinds the value that it checks"
)]
mod tests {
    use super::*;
    use crate::{ConnectionString, QuicClientConfig, QuicClientConfigBuilder};

    const QUIC_URL: &str = "iggy+quic://user:secret@127.0.0.1:8080";

    fn parse(options: &str) -> Result<QuicConnectionStringOptions, IggyError> {
        QuicConnectionStringOptions::parse_options(options)
    }

    fn duration(value: &str) -> IggyDuration {
        IggyDuration::from_str(value).unwrap()
    }

    fn client_config(options: &str) -> QuicClientConfig {
        let connection_string =
            ConnectionString::<QuicConnectionStringOptions>::new(&format!("{QUIC_URL}?{options}"))
                .unwrap();
        QuicClientConfig::from(connection_string)
    }

    #[test]
    fn given_a_client_rack_when_parsing_should_propagate_it_and_refuse_a_blank_one() {
        assert_eq!(QuicClientConfig::default().client_rack, None);
        assert_eq!(
            client_config("client_rack=zone-a").client_rack.as_deref(),
            Some("zone-a")
        );
        assert!(matches!(
            parse("client_rack="),
            Err(IggyError::InvalidConnectionString)
        ));
        // The server refuses a blank node rack, so a blank rack could match no
        // node.
        assert!(matches!(
            parse("client_rack=   "),
            Err(IggyError::InvalidConnectionString)
        ));
    }

    #[test]
    fn cooldown_canonical_and_deprecated_keys_have_identical_values() {
        let canonical = parse("reestablish_after=500ms").unwrap();
        let deprecated = parse("reconnection_reestablish_after=500ms").unwrap();

        assert_eq!(
            canonical.reconnection().reestablish_after,
            duration("500ms")
        );
        assert_eq!(
            canonical.reconnection().reestablish_after,
            deprecated.reconnection().reestablish_after
        );
        assert_eq!(
            parse("reestablish_after=0")
                .unwrap()
                .reconnection()
                .reestablish_after,
            duration("0")
        );
    }

    #[test]
    fn cooldown_last_occurrence_wins_in_original_order() {
        for (options, expected) in [
            (
                "reconnection_reestablish_after=100ms&reestablish_after=500ms",
                "500ms",
            ),
            (
                "reestablish_after=500ms&reconnection_reestablish_after=100ms",
                "100ms",
            ),
            ("reestablish_after=100ms&reestablish_after=500ms", "500ms"),
            (
                "reconnection_reestablish_after=100ms&reconnection_reestablish_after=500ms",
                "500ms",
            ),
        ] {
            assert_eq!(
                parse(options).unwrap().reconnection().reestablish_after,
                duration(expected),
                "{options}"
            );
        }
    }

    #[test]
    fn cooldown_rejects_invalid_values_even_when_later_overridden() {
        for options in [
            "reestablish_after=invalid",
            "reconnection_reestablish_after=invalid",
            "reestablish_after=500",
            "reestablish_after=invalid&reconnection_reestablish_after=1s",
            "reconnection_reestablish_after=invalid&reestablish_after=1s",
            "reestablish_after=1s&reestablish_after=invalid",
            "reconnection_reestablish_after=1s&reconnection_reestablish_after=invalid",
            "reestablish_after=",
        ] {
            assert!(
                matches!(parse(options), Err(IggyError::InvalidConnectionString)),
                "{options}"
            );
        }
    }

    #[test]
    fn cooldown_defaults_and_retry_option_remain_unchanged() {
        assert_eq!(
            QuicConnectionStringOptions::default()
                .reconnection()
                .reestablish_after,
            duration("5s")
        );
        assert_eq!(
            parse("reconnection_max_retries=unlimited")
                .unwrap()
                .reconnection()
                .reestablish_after,
            duration("5s")
        );
        assert_eq!(
            parse("reconnection_max_retries=3").unwrap().retries(),
            Some(3)
        );
        assert_eq!(
            parse("reconnection_max_retries=unlimited")
                .unwrap()
                .retries(),
            None
        );
        assert!(matches!(
            parse("reconnection_max_retries=invalid"),
            Err(IggyError::InvalidConnectionString)
        ));
        assert!(matches!(
            parse("reconnection_retries=3"),
            Err(IggyError::InvalidConnectionString)
        ));
    }

    #[test]
    fn tls_canonical_and_deprecated_keys_accept_exact_booleans() {
        for key in ["tls_validate_certificate", "validate_certificate"] {
            for (value, expected) in [("true", true), ("false", false)] {
                let options = parse(&format!("{key}={value}")).unwrap();
                assert_eq!(options.validate_certificate(), expected, "{key}={value}");
            }
        }
        assert!(!QuicConnectionStringOptions::default().validate_certificate());
        assert!(
            !parse("reconnection_max_retries=1")
                .unwrap()
                .validate_certificate()
        );
    }

    #[test]
    fn tls_last_occurrence_wins_in_original_order() {
        for (options, expected) in [
            (
                "tls_validate_certificate=true&validate_certificate=false",
                false,
            ),
            (
                "validate_certificate=false&tls_validate_certificate=true",
                true,
            ),
            (
                "tls_validate_certificate=false&tls_validate_certificate=true",
                true,
            ),
            (
                "validate_certificate=true&validate_certificate=false",
                false,
            ),
            (
                "validate_certificate=true&tls_validate_certificate=false",
                false,
            ),
            (
                "tls_validate_certificate=false&validate_certificate=true",
                true,
            ),
        ] {
            assert_eq!(
                parse(options).unwrap().validate_certificate(),
                expected,
                "{options}"
            );
        }
    }

    #[test]
    fn tls_rejects_invalid_values_even_when_later_overridden() {
        for key in ["tls_validate_certificate", "validate_certificate"] {
            for value in [
                concat!("tu", "re"),
                "invalid",
                "yes",
                "1",
                "",
                "TRUE",
                "False",
                "0",
            ] {
                let options = format!("{key}={value}");
                assert!(
                    matches!(parse(&options), Err(IggyError::InvalidConnectionString)),
                    "{options}"
                );
            }
            let options = format!("{key}=invalid&tls_validate_certificate=true");
            assert!(
                matches!(parse(&options), Err(IggyError::InvalidConnectionString)),
                "{options}"
            );
            let options = format!("tls_validate_certificate=true&{key}=invalid");
            assert!(
                matches!(parse(&options), Err(IggyError::InvalidConnectionString)),
                "{options}"
            );
        }
    }

    #[test]
    fn connection_string_options_propagate_to_quic_client_config() {
        let canonical = client_config(
            "reestablish_after=750ms&tls_validate_certificate=true&reconnection_max_retries=2",
        );
        let deprecated = client_config(
            "reconnection_reestablish_after=750ms&validate_certificate=true&reconnection_max_retries=2",
        );
        assert_eq!(canonical.reconnection.reestablish_after, duration("750ms"));
        assert_eq!(
            canonical.reconnection.reestablish_after,
            deprecated.reconnection.reestablish_after
        );
        assert!(canonical.validate_certificate);
        assert!(deprecated.validate_certificate);
        assert_eq!(canonical.reconnection.max_retries, Some(2));
        assert_eq!(deprecated.reconnection.max_retries, Some(2));

        let disabled = client_config("tls_validate_certificate=false");
        assert!(!disabled.validate_certificate);
        let deprecated_disabled = client_config("validate_certificate=false");
        assert!(!deprecated_disabled.validate_certificate);

        let mixed = client_config(
            "validate_certificate=false&tls_validate_certificate=true&reestablish_after=1s&reconnection_reestablish_after=2s",
        );
        assert!(mixed.validate_certificate);
        assert_eq!(mixed.reconnection.reestablish_after, duration("2s"));

        let omitted = ConnectionString::<QuicConnectionStringOptions>::new(QUIC_URL).unwrap();
        let omitted = QuicClientConfig::from(omitted);
        assert!(!omitted.validate_certificate);
        assert_eq!(omitted.reconnection.reestablish_after, duration("5s"));
    }

    #[test]
    fn existing_public_quic_builder_and_config_api_are_compatible() {
        let config = QuicClientConfigBuilder::new()
            .with_validate_certificate(true)
            .with_reestablish_after(duration("750ms"))
            .with_reconnection_max_retries(Some(2))
            .build()
            .unwrap();
        assert!(config.validate_certificate);
        assert_eq!(config.reconnection.reestablish_after, duration("750ms"));
        assert_eq!(config.reconnection.max_retries, Some(2));

        let mut default_config = QuicClientConfig::default();
        assert!(!default_config.validate_certificate);
        default_config.validate_certificate = true;
        assert!(default_config.validate_certificate);
    }

    #[test]
    fn retry_and_interval_occurrences_reject_invalid_values_before_overrides() {
        for value in ["invalid", "-1", "4294967296", ""] {
            let options = format!("reconnection_max_retries={value}&reconnection_max_retries=2");
            assert!(
                matches!(parse(&options), Err(IggyError::InvalidConnectionString)),
                "{options}"
            );
        }
        for key in ["reconnection_interval", "heartbeat_interval"] {
            for value in ["invalid", "500", "", "18446744073709551616s"] {
                let options = format!("{key}={value}&{key}=1s");
                assert!(
                    matches!(parse(&options), Err(IggyError::InvalidConnectionString)),
                    "{options}"
                );
            }
        }
    }
}
