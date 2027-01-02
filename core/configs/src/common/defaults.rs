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

//! The embedded `core/server/config.toml` ([`SERVER_CONFIG`]) and the
//! `Default` impls of the shared sections, read from it.

use std::collections::BTreeMap;

use iggy_common::IggyDuration;

use super::http::{
    HttpConfig, HttpCorsConfig, HttpJwtConfig, HttpMetricsConfig, HttpOidcConfig, HttpTlsConfig,
};
use super::server::{
    ConsumerGroupConfig, HeartbeatConfig, MemoryPoolConfig, MessagesMaintenanceConfig,
    PersonalAccessTokenCleanerConfig, PersonalAccessTokenConfig, TelemetryConfig,
    TelemetryLogsConfig, TelemetryTracesConfig,
};
use super::system::{EncryptionConfig, LoggingConfig, RuntimeConfig};

static_toml::static_toml! {
    // static_toml resolves relative to CARGO_MANIFEST_DIR (core/configs/).
    // The macro puts this attribute on the type module it generates from
    // the TOML keys, not on the static.
    #[expect(
        missing_docs,
        clippy::trailing_empty_array,
        reason = "static_toml generates one undocumented type per TOML key, and an empty TOML array becomes a [(); 0] field"
    )]
    pub static SERVER_CONFIG = include_toml!("../server/config.toml");
}

impl Default for MessagesMaintenanceConfig {
    #[expect(
        clippy::unwrap_used,
        reason = "SERVER_CONFIG embeds core/server/config.toml at build time, and every value in it parses"
    )]
    fn default() -> Self {
        Self {
            cleaner_enabled: SERVER_CONFIG.data_maintenance.messages.cleaner_enabled,
            interval: SERVER_CONFIG
                .data_maintenance
                .messages
                .interval
                .parse()
                .unwrap(),
        }
    }
}

impl Default for HttpConfig {
    #[expect(
        clippy::unwrap_used,
        reason = "SERVER_CONFIG embeds core/server/config.toml at build time, and every value in it parses"
    )]
    fn default() -> Self {
        Self {
            enabled: SERVER_CONFIG.http.enabled,
            address: SERVER_CONFIG.http.address.parse().unwrap(),
            max_request_size: SERVER_CONFIG.http.max_request_size.parse().unwrap(),
            web_ui: SERVER_CONFIG.http.web_ui,
            cors: HttpCorsConfig::default(),
            jwt: HttpJwtConfig::default(),
            oidc: HttpOidcConfig::default(),
            metrics: HttpMetricsConfig::default(),
            tls: HttpTlsConfig::default(),
        }
    }
}

impl Default for HttpCorsConfig {
    fn default() -> Self {
        Self {
            enabled: SERVER_CONFIG.http.cors.enabled,
            allowed_methods: SERVER_CONFIG
                .http
                .cors
                .allowed_methods
                .iter()
                .map(|s| s.parse().unwrap())
                .collect(),
            allowed_origins: SERVER_CONFIG
                .http
                .cors
                .allowed_origins
                .iter()
                .map(|s| s.parse().unwrap())
                .collect(),
            allowed_headers: SERVER_CONFIG
                .http
                .cors
                .allowed_headers
                .iter()
                .map(|s| s.parse().unwrap())
                .collect(),
            exposed_headers: SERVER_CONFIG
                .http
                .cors
                .exposed_headers
                .iter()
                .map(|s| s.parse().unwrap())
                .collect(),
            allow_credentials: SERVER_CONFIG.http.cors.allow_credentials,
            allow_private_network: SERVER_CONFIG.http.cors.allow_private_network,
        }
    }
}

impl Default for HttpJwtConfig {
    #[expect(
        clippy::unwrap_used,
        reason = "SERVER_CONFIG embeds core/server/config.toml at build time, and every value in it parses"
    )]
    fn default() -> Self {
        Self {
            algorithm: SERVER_CONFIG.http.jwt.algorithm.parse().unwrap(),
            issuer: SERVER_CONFIG.http.jwt.issuer.parse().unwrap(),
            audience: SERVER_CONFIG.http.jwt.audience.parse().unwrap(),
            valid_issuers: SERVER_CONFIG
                .http
                .jwt
                .valid_issuers
                .iter()
                .map(|s| s.parse().unwrap())
                .collect(),
            valid_audiences: SERVER_CONFIG
                .http
                .jwt
                .valid_audiences
                .iter()
                .map(|s| s.parse().unwrap())
                .collect(),
            access_token_expiry: SERVER_CONFIG.http.jwt.access_token_expiry.parse().unwrap(),
            clock_skew: SERVER_CONFIG.http.jwt.clock_skew.parse().unwrap(),
            not_before: SERVER_CONFIG.http.jwt.not_before.parse().unwrap(),
            encoding_secret: SERVER_CONFIG.http.jwt.encoding_secret.parse().unwrap(),
            decoding_secret: SERVER_CONFIG.http.jwt.decoding_secret.parse().unwrap(),
            use_base64_secret: SERVER_CONFIG.http.jwt.use_base_64_secret,
            trusted_issuers: None,
        }
    }
}

impl Default for HttpOidcConfig {
    fn default() -> Self {
        Self {
            enabled: SERVER_CONFIG.http.oidc.enabled,
            display_name: SERVER_CONFIG.http.oidc.display_name.to_owned(),
            issuer: SERVER_CONFIG.http.oidc.issuer.to_owned(),
            client_id: SERVER_CONFIG.http.oidc.client_id.to_owned(),
            client_secret: SERVER_CONFIG.http.oidc.client_secret.to_owned(),
            public_url: SERVER_CONFIG.http.oidc.public_url.to_owned(),
            scopes: SERVER_CONFIG
                .http
                .oidc
                .scopes
                .iter()
                .map(|&scope| scope.to_owned())
                .collect(),
            username_claim: SERVER_CONFIG.http.oidc.username_claim.to_owned(),
            required_claims: BTreeMap::new(),
        }
    }
}

impl Default for HttpMetricsConfig {
    fn default() -> Self {
        Self {
            enabled: SERVER_CONFIG.http.metrics.enabled,
            endpoint: SERVER_CONFIG.http.metrics.endpoint.parse().unwrap(),
            topic_gauges: SERVER_CONFIG.http.metrics.topic_gauges,
        }
    }
}

impl Default for HttpTlsConfig {
    fn default() -> Self {
        Self {
            enabled: SERVER_CONFIG.http.tls.enabled,
            cert_file: SERVER_CONFIG.http.tls.cert_file.parse().unwrap(),
            key_file: SERVER_CONFIG.http.tls.key_file.parse().unwrap(),
        }
    }
}

impl Default for PersonalAccessTokenConfig {
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "SERVER_CONFIG embeds core/server/config.toml at build time, and its integers are small and non-negative"
    )]
    fn default() -> Self {
        Self {
            max_tokens_per_user: SERVER_CONFIG.personal_access_token.max_tokens_per_user as u32,
            cleaner: PersonalAccessTokenCleanerConfig::default(),
        }
    }
}

impl Default for PersonalAccessTokenCleanerConfig {
    #[expect(
        clippy::unwrap_used,
        reason = "SERVER_CONFIG embeds core/server/config.toml at build time, and every value in it parses"
    )]
    fn default() -> Self {
        Self {
            enabled: SERVER_CONFIG.personal_access_token.cleaner.enabled,
            interval: SERVER_CONFIG
                .personal_access_token
                .cleaner
                .interval
                .parse()
                .unwrap(),
        }
    }
}

impl Default for HeartbeatConfig {
    #[expect(
        clippy::unwrap_used,
        reason = "SERVER_CONFIG embeds core/server/config.toml at build time, and every value in it parses"
    )]
    fn default() -> Self {
        Self {
            enabled: SERVER_CONFIG.heartbeat.enabled,
            interval: SERVER_CONFIG.heartbeat.interval.parse().unwrap(),
        }
    }
}

impl Default for ConsumerGroupConfig {
    #[expect(
        clippy::unwrap_used,
        reason = "SERVER_CONFIG embeds core/server/config.toml at build time, and every value in it parses"
    )]
    fn default() -> Self {
        Self {
            heartbeat_interval: SERVER_CONFIG
                .consumer_group
                .heartbeat_interval
                .parse()
                .unwrap(),
            rebalancing_timeout: SERVER_CONFIG
                .consumer_group
                .rebalancing_timeout
                .parse()
                .unwrap(),
        }
    }
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            path: SERVER_CONFIG.runtime.path.parse().unwrap(),
        }
    }
}

impl Default for LoggingConfig {
    #[expect(
        clippy::unwrap_used,
        reason = "SERVER_CONFIG embeds core/server/config.toml at build time, and every value in it parses"
    )]
    fn default() -> Self {
        Self {
            path: SERVER_CONFIG.logging.path.parse().unwrap(),
            level: SERVER_CONFIG.logging.level.parse().unwrap(),
            file_enabled: SERVER_CONFIG.logging.file_enabled,
            max_file_size: SERVER_CONFIG.logging.max_file_size.parse().unwrap(),
            max_total_size: SERVER_CONFIG.logging.max_total_size.parse().unwrap(),
            rotation_check_interval: SERVER_CONFIG
                .logging
                .rotation_check_interval
                .parse()
                .unwrap(),
            retention: SERVER_CONFIG.logging.retention.parse().unwrap(),
            sysinfo_print_interval: default_sysinfo_print_interval(),
        }
    }
}

#[expect(
    clippy::unwrap_used,
    reason = "SERVER_CONFIG embeds core/server/config.toml at build time, and every value in it parses"
)]
pub(crate) fn default_sysinfo_print_interval() -> IggyDuration {
    SERVER_CONFIG
        .logging
        .sysinfo_print_interval
        .parse()
        .unwrap()
}

impl Default for EncryptionConfig {
    fn default() -> Self {
        Self {
            enabled: SERVER_CONFIG.encryption.enabled,
            key: SERVER_CONFIG.encryption.key.parse().unwrap(),
            previous_keys: Vec::new(),
            retired_kek_fingerprints: Vec::new(),
        }
    }
}

impl Default for MemoryPoolConfig {
    #[expect(
        clippy::unwrap_used,
        reason = "SERVER_CONFIG embeds core/server/config.toml at build time, and every value in it parses"
    )]
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "SERVER_CONFIG embeds core/server/config.toml at build time, and its integers are small and non-negative"
    )]
    fn default() -> Self {
        Self {
            enabled: SERVER_CONFIG.memory_pool.enabled,
            size: SERVER_CONFIG.memory_pool.size.parse().unwrap(),
            bucket_capacity: SERVER_CONFIG.memory_pool.bucket_capacity as u32,
        }
    }
}

impl Default for TelemetryConfig {
    fn default() -> Self {
        Self {
            enabled: SERVER_CONFIG.telemetry.enabled,
            service_name: SERVER_CONFIG.telemetry.service_name.parse().unwrap(),
            logs: TelemetryLogsConfig::default(),
            traces: TelemetryTracesConfig::default(),
        }
    }
}

impl Default for TelemetryLogsConfig {
    #[expect(
        clippy::unwrap_used,
        reason = "SERVER_CONFIG embeds core/server/config.toml at build time, and every value in it parses"
    )]
    fn default() -> Self {
        Self {
            transport: SERVER_CONFIG.telemetry.logs.transport.parse().unwrap(),
            endpoint: SERVER_CONFIG.telemetry.logs.endpoint.parse().unwrap(),
        }
    }
}

impl Default for TelemetryTracesConfig {
    #[expect(
        clippy::unwrap_used,
        reason = "SERVER_CONFIG embeds core/server/config.toml at build time, and every value in it parses"
    )]
    fn default() -> Self {
        Self {
            transport: SERVER_CONFIG.telemetry.traces.transport.parse().unwrap(),
            endpoint: SERVER_CONFIG.telemetry.traces.endpoint.parse().unwrap(),
        }
    }
}
