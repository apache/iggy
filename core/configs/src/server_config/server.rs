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

//! [`ServerConfig`], the root of the `iggy-server` config, and its loader.

use super::COMPONENT;
use super::cluster::ClusterConfig;
use super::external_auth::ExternalAuthConfig;
use super::geo::GeoConfig;
use super::ipc::IpcConfig;
use super::message_bus::MessageBusConfig;
use super::metadata::MetadataConfig;
use super::node::NodeConfig;
use super::partition::PartitionConfig;
use super::quic::QuicConfig;
use super::sharding::ShardingConfig;
use super::tcp::TcpConfig;
use super::tiered_storage::TieredStorageConfig;
use super::websocket::WebSocketConfig;
use crate::ConfigurationError;
use crate::common::http::HttpConfig;
use crate::common::system::{EncryptionConfig, LoggingConfig, RuntimeConfig};
use configs::{
    ConfigEnv, ConfigEnvMappings, ConfigProvider, FileConfigProvider, RelocatedKey,
    RelocatedTarget, TypedEnvProvider,
};
use err_trail::ErrContext;
use figment::providers::{Format, Toml};
use figment::value::Dict;
use figment::{Metadata, Profile, Provider};
use iggy_common::Validatable;
use serde::{Deserialize, Serialize};
use server_common::bootstrap::SystemPaths;
use std::env;

pub use crate::common::server::{
    ConsumerGroupConfig, DataMaintenanceConfig, HeartbeatConfig, MemoryPoolConfig,
    MessagesMaintenanceConfig, PersonalAccessTokenCleanerConfig, PersonalAccessTokenConfig,
    TelemetryConfig, TelemetryLogsConfig, TelemetryTracesConfig, TelemetryTransport,
};

pub(super) const QUIC_ADDRESS: &str = "quic.address";

/// Vars used by sibling binaries (iggy CLI) or test/CI-only. These suppress
/// unknown-name warnings but are not advertised by the server.
const SERVER_SCAN_ONLY_ENV_VARS: &[&str] = &[
    "IGGY_REQUIRE_DIRECT_IO",
    "IGGY_TEST_VERBOSE",
    "IGGY_TEST_CLUSTER_NODES",
    "IGGY_TEST_CLEANUP_DISABLED",
    "IGGY_CI_BUILD",
    "IGGY_HOME",
    "IGGY_USERNAME",
    "IGGY_PASSWORD",
    "IGGY_TOKEN",
];

/// Non-config env vars supported by the server and advertised to operators.
const SERVER_RUNTIME_ENV_VARS: &[&str] = &[
    "IGGY_CONFIG_PATH",
    "IGGY_ENV_PATH",
    crate::configs_impl::DISPLAY_CONFIG_ENV,
    "IGGY_ROOT_USERNAME",
    "IGGY_ROOT_PASSWORD",
    "IGGY_SHARD_RUNTIME_CAPACITY",
    "IGGY_SHARD_EVENT_INTERVAL",
];

/// Non-config vars advertised by `iggy-server --list-config-env-vars`.
pub fn server_runtime_env_vars() -> impl Iterator<Item = &'static str> {
    SERVER_RUNTIME_ENV_VARS.iter().copied()
}

/// All non-config vars accepted by the server's unknown-name scan.
pub fn server_process_env_vars() -> impl Iterator<Item = &'static str> {
    SERVER_RUNTIME_ENV_VARS
        .iter()
        .chain(SERVER_SCAN_ONLY_ENV_VARS)
        .copied()
}

pub(crate) const SERVER_ALLOWED_ENV_PREFIXES: &[&str] =
    &["IGGY_CONNECTORS_", "IGGY_KAFKA_", "IGGY_MCP_", "IGGY_TEST_"];

/// `http.oidc.required_claims` has no variable, and a server that ignored one
/// would let in the people whom the operator meant to keep out.
const SERVER_STRICT_ENV_PREFIXES: &[&str] = &["IGGY_HTTP_OIDC_"];

/// The keys that `#[config_env(skip)]` leaves without a variable.
const SERVER_FILE_ONLY_KEYS: &[&str] = &["http.oidc.required_claims"];

const DEFAULT_CONFIG_PATH: &str = "core/server/config.toml";

/// Server config keys that became per-topic options, or went away with the
/// feature they configured.
///
/// The provider refuses to boot while any of them is still set, in the config
/// file or in the environment. See [`RelocatedKey`] for why a warning is not
/// enough. The partition knobs matter most: they are create-only options now,
/// so a topic that boots without one can never be given it afterwards.
const RELOCATED_CONFIG_KEYS: &[RelocatedKey] = &[
    // Refuse obsolete layout overrides instead of silently reading another directory.
    RelocatedKey {
        path: "partition.path",
        replacement: RelocatedTarget::Removed,
    },
    RelocatedKey {
        path: "system.path",
        replacement: RelocatedTarget::MovedTo("path"),
    },
    RelocatedKey {
        path: "system.runtime",
        replacement: RelocatedTarget::MovedTo("runtime"),
    },
    RelocatedKey {
        path: "system.logging",
        replacement: RelocatedTarget::MovedTo("logging"),
    },
    RelocatedKey {
        path: "system.encryption",
        replacement: RelocatedTarget::MovedTo("encryption"),
    },
    RelocatedKey {
        path: "system.partition",
        replacement: RelocatedTarget::MovedTo("partition"),
    },
    RelocatedKey {
        path: "system.sharding",
        replacement: RelocatedTarget::MovedTo("sharding"),
    },
    RelocatedKey {
        path: "system.memory_pool",
        replacement: RelocatedTarget::MovedTo("memory_pool"),
    },
    RelocatedKey {
        path: "stream",
        replacement: RelocatedTarget::Removed,
    },
    RelocatedKey {
        path: "topic",
        replacement: RelocatedTarget::Removed,
    },
    // Reject the removed table and every former environment mapping beneath it.
    RelocatedKey {
        path: "system",
        replacement: RelocatedTarget::Removed,
    },
    RelocatedKey {
        path: "partition.consumer_offset_enforce_fsync",
        replacement: RelocatedTarget::TopicOption("consumer_offset_durability"),
    },
    // The whole table, not just its leaves. Caps are compile-time constants
    // enforced at admission, so a per-node value could only diverge from them.
    RelocatedKey {
        path: "extra",
        replacement: RelocatedTarget::Removed,
    },
    // Refusing the old key keeps an operator's timeout from changing without
    // notice.
    RelocatedKey {
        path: "consumer_group.session_timeout",
        replacement: RelocatedTarget::Superseded(
            "the session timeout is now 1.2 x heartbeat.interval",
        ),
    },
];

/// Top-level on-disk config schema for the `iggy-server` binary.
///
/// Composes the shared section types from `crate::common` with the
/// transport, cluster, metadata and [`MessageBusConfig`] sections owned
/// by `super`.
#[derive(Debug, Deserialize, Serialize, Clone, ConfigEnv)]
#[config_env(prefix = "IGGY_", name = "iggy-server-config")]
#[serde(deny_unknown_fields)]
pub struct ServerConfig {
    /// The `[consumer_group]` section.
    pub consumer_group: ConsumerGroupConfig,
    /// The `[data_maintenance]` section.
    pub data_maintenance: DataMaintenanceConfig,
    /// The `[node]` section, the settings of this node alone.
    #[serde(default)]
    pub node: NodeConfig,
    /// The `[personal_access_token]` section.
    #[serde(default)]
    pub personal_access_token: PersonalAccessTokenConfig,
    /// The `[heartbeat]` section.
    pub heartbeat: HeartbeatConfig,
    /// Root directory of the server data. The other data paths are relative
    /// to it.
    pub path: String,
    /// The `[runtime]` section.
    pub runtime: RuntimeConfig,
    /// The `[logging]` section.
    pub logging: LoggingConfig,
    /// The `[encryption]` section.
    pub encryption: EncryptionConfig,
    /// The `[memory_pool]` section.
    pub memory_pool: MemoryPoolConfig,
    /// The `[sharding]` section.
    pub sharding: ShardingConfig,
    /// The `[quic]` section.
    pub quic: QuicConfig,
    /// The `[tcp]` section.
    pub tcp: TcpConfig,
    /// The `[http]` section.
    pub http: HttpConfig,
    /// The `[websocket]` section.
    pub websocket: WebSocketConfig,
    /// The `[telemetry]` section.
    pub telemetry: TelemetryConfig,
    /// The `[cluster]` section.
    pub cluster: ClusterConfig,
    /// The `[metadata]` section.
    pub metadata: MetadataConfig,
    /// The `[partition]` section.
    pub partition: PartitionConfig,
    /// The `[message_bus]` section.
    pub message_bus: MessageBusConfig,
    /// The `[external_auth]` section.
    #[serde(default)]
    pub external_auth: ExternalAuthConfig,
    /// The `[tiered_storage]` section.
    #[serde(default)]
    pub tiered_storage: TieredStorageConfig,
    /// The `[geo]` section.
    #[serde(default)]
    pub geo: GeoConfig,
    /// The shared memory link for clients on the same host.
    #[serde(default)]
    pub ipc: IpcConfig,
}

/// One client-facing listener, as the client-facing address derivation and
/// boot validation see it.
///
/// It holds the config key naming its bind address, that address as written,
/// and whether the listener is switched on.
pub struct ClientListener<'a> {
    /// Config key of the bind address, for example `tcp.address`.
    pub key: &'static str,
    /// The bind address as written in the config.
    pub address: &'a str,
    /// Whether the listener is on.
    pub enabled: bool,
}

impl ServerConfig {
    /// The client-facing listeners, in the order the derived client-facing
    /// address prefers them. TCP leads: it is the binary protocol every SDK
    /// speaks, so it is the listener an address derived for clients should
    /// describe whenever it is running.
    #[must_use]
    pub fn client_listeners(&self) -> [ClientListener<'_>; 4] {
        [
            ClientListener {
                key: "tcp.address",
                address: &self.tcp.address,
                enabled: self.tcp.enabled,
            },
            ClientListener {
                key: "websocket.address",
                address: &self.websocket.address,
                enabled: self.websocket.enabled,
            },
            ClientListener {
                key: QUIC_ADDRESS,
                address: &self.quic.address,
                enabled: self.quic.enabled,
            },
            ClientListener {
                key: "http.address",
                address: &self.http.address,
                enabled: self.http.enabled,
            },
        ]
    }

    /// The listener whose bind address cluster metadata derives this node's
    /// client-facing address from when `node.advertised_address` is unset:
    /// the first enabled one. `None` when every client-facing listener is
    /// off, which leaves no address for a client to dial and nothing to
    /// publish.
    #[must_use]
    pub fn derived_address_listener(&self) -> Option<ClientListener<'_>> {
        self.client_listeners()
            .into_iter()
            .find(|listener| listener.enabled)
    }

    /// Load server configuration from file and environment variables.
    ///
    /// The path comes from `IGGY_CONFIG_PATH` or defaults to
    /// `core/server/config.toml`; missing on-disk paths fall through
    /// to the embedded default TOML; env-var overrides flow through the
    /// [`ServerConfigEnvProvider`]; the result is validated before
    /// returning.
    ///
    /// # Errors
    /// Returns [`ConfigurationError`] when the config cannot be parsed
    /// from the configured source(s) or fails [`Validatable::validate`].
    pub async fn load() -> Result<Self, ConfigurationError> {
        let cfg = Self::read().await?;
        cfg.validate().error(|e: &configs::ConfigurationError| {
            format!("{COMPONENT} (error: {e}) - failed to validate server config")
        })?;
        Ok(cfg)
    }

    /// Reads the configured settings before boot resolves a durable cluster roster.
    ///
    /// # Errors
    /// Returns the provider's error if the configuration cannot be parsed.
    pub async fn read() -> Result<Self, ConfigurationError> {
        let config_path =
            env::var("IGGY_CONFIG_PATH").unwrap_or_else(|_| DEFAULT_CONFIG_PATH.to_string());
        Self::config_provider(&config_path)
            .load_config()
            .await
            .error(|e: &configs::ConfigurationError| {
                format!("{COMPONENT} (error: {e}) - failed to load server config")
            })
    }

    /// Build the file-backed config provider with the embedded default
    /// TOML and the type-safe env-var provider attached.
    #[must_use]
    pub fn config_provider(config_path: &str) -> FileConfigProvider<ServerConfigEnvProvider> {
        let default_config = Toml::string(include_str!("../../../server/config.toml"));
        FileConfigProvider::new(
            config_path.to_string(),
            ServerConfigEnvProvider::default(),
            true,
            Some(default_config),
        )
        .with_relocated_keys(Self::ENV_PREFIX, RELOCATED_CONFIG_KEYS)
        .with_known_env_names(
            Self::all_env_var_names()
                .into_iter()
                .chain(server_process_env_vars())
                .collect(),
        )
        .with_allowed_env_prefixes(SERVER_ALLOWED_ENV_PREFIXES)
        .with_strict_env_prefixes(SERVER_STRICT_ENV_PREFIXES)
        .with_file_only_keys(SERVER_FILE_ONLY_KEYS)
    }

    /// All recognised env var names for [`ServerConfig`].
    #[must_use]
    pub fn all_env_var_names() -> Vec<&'static str> {
        <Self as ConfigEnvMappings>::all_env_var_names()
    }
}

/// Type-safe environment provider for [`ServerConfig`].
///
/// Uses the [`ConfigEnvMappings`] trait generated by `#[derive(ConfigEnv)]`
/// to look up known env var names directly, eliminating path ambiguity.
#[derive(Debug, Clone)]
pub struct ServerConfigEnvProvider {
    provider: TypedEnvProvider<ServerConfig>,
}

impl Default for ServerConfigEnvProvider {
    fn default() -> Self {
        Self {
            // `ServerConfig::config_provider` checks every `IGGY_` name before
            // this provider runs.
            provider: TypedEnvProvider::from_config(ServerConfig::ENV_PREFIX)
                .without_unknown_env_var_check(),
        }
    }
}

impl Provider for ServerConfigEnvProvider {
    fn metadata(&self) -> Metadata {
        Metadata::named(ServerConfig::ENV_PROVIDER_NAME)
    }

    fn data(&self) -> Result<figment::value::Map<Profile, Dict>, figment::Error> {
        self.provider.deserialize().map_err(|e| {
            figment::Error::from(format!(
                "Cannot deserialize environment variables for server config: {e}"
            ))
        })
    }
}

impl ServerConfig {
    /// The root data directory, `path`.
    #[must_use]
    pub fn get_system_path(&self) -> String {
        self.path.clone()
    }

    /// `{path}/state`, the directory of the state files.
    #[must_use]
    pub fn get_state_path(&self) -> String {
        format!("{}/state", self.get_system_path())
    }

    /// `{path}/state/log`, the state log file.
    #[must_use]
    pub fn get_state_messages_file_path(&self) -> String {
        format!("{}/log", self.get_state_path())
    }

    /// `{path}/state/info`.
    #[must_use]
    pub fn get_state_info_path(&self) -> String {
        format!("{}/info", self.get_state_path())
    }

    /// `{path}/state/tokens`.
    #[must_use]
    pub fn get_state_tokens_path(&self) -> String {
        format!("{}/tokens", self.get_state_path())
    }

    /// `{path}/{runtime.path}`, the directory of the runtime data.
    #[must_use]
    pub fn get_runtime_path(&self) -> String {
        format!("{}/{}", self.get_system_path(), self.runtime.path)
    }

    /// `{path}/streams`, the parent directory of all stream data.
    #[must_use]
    pub fn get_streams_path(&self) -> String {
        format!("{}/streams", self.get_system_path())
    }

    /// `{path}/streams/{stream_id}`, the data directory of one stream.
    #[must_use]
    pub fn get_stream_path(&self, stream_id: usize) -> String {
        format!("{}/{}", self.get_streams_path(), stream_id)
    }

    /// The `topics` directory inside the directory of stream `stream_id`.
    #[must_use]
    pub fn get_topics_path(&self, stream_id: usize) -> String {
        format!("{}/topics", self.get_stream_path(stream_id))
    }

    /// The data directory of topic `topic_id` of stream `stream_id`.
    #[must_use]
    pub fn get_topic_path(&self, stream_id: usize, topic_id: usize) -> String {
        format!("{}/{}", self.get_topics_path(stream_id), topic_id)
    }

    /// The `partitions` directory inside the directory of one topic.
    #[must_use]
    pub fn get_partitions_path(&self, stream_id: usize, topic_id: usize) -> String {
        format!("{}/partitions", self.get_topic_path(stream_id, topic_id))
    }

    /// The data directory of partition `partition_id` of one topic.
    #[must_use]
    pub fn get_partition_path(
        &self,
        stream_id: usize,
        topic_id: usize,
        partition_id: usize,
    ) -> String {
        format!(
            "{}/{}",
            self.get_partitions_path(stream_id, topic_id),
            partition_id
        )
    }
}

impl SystemPaths for ServerConfig {
    fn get_system_path(&self) -> String {
        Self::get_system_path(self)
    }

    fn get_state_path(&self) -> String {
        Self::get_state_path(self)
    }

    fn get_state_messages_file_path(&self) -> String {
        Self::get_state_messages_file_path(self)
    }

    fn get_streams_path(&self) -> String {
        Self::get_streams_path(self)
    }

    fn get_runtime_path(&self) -> String {
        Self::get_runtime_path(self)
    }
}

#[cfg(test)]
#[expect(
    unsafe_code,
    reason = "serial_test runs the tests that change the environment alone, so no other thread reads the environment meanwhile"
)]
mod tests {
    use super::super::geo::GeoPeerConfig;
    use super::super::tcp::ClientAuthMode;
    use super::super::tiered_storage::{GcsAuth, S3UrlStyle, TieredStorageBackend};
    use super::*;
    use figment::Figment;
    use figment::providers::Serialized;
    use iggy_common::IggyByteSize;
    use std::time::Duration;

    /// The embedded default TOML deserializes into a fully populated
    /// [`ServerConfig`] and passes validation. Exercises the
    /// `include_str!` resolution and the deserialization of every
    /// section without depending on an async runtime in `dev-deps`.
    #[test]
    fn embedded_default_toml_deserializes_and_validates() {
        let toml_str = include_str!("../../../server/config.toml");
        let cfg: ServerConfig = Figment::new()
            .merge(Toml::string(toml_str))
            .extract()
            .expect("embedded TOML deserializes");
        cfg.validate().expect("embedded default validates");

        // Spot-check: defaults match the runtime crate's invariants.
        assert_eq!(cfg.message_bus.max_batch, 256);
        assert_eq!(cfg.message_bus.peer_queue_capacity, 4096);
        assert_eq!(cfg.message_bus.connections_max, None);
        assert_eq!(ServerConfig::default().message_bus.connections_max, None);
    }

    #[test]
    #[serial_test::serial]
    fn given_zero_connections_max_env_var_when_loading_should_disable_the_cap() {
        const NAME: &str = "IGGY_MESSAGE_BUS_CONNECTIONS_MAX";
        assert!(ServerConfig::all_env_var_names().contains(&NAME));
        // SAFETY: `serial_test::serial` keeps other tests off the environment.
        unsafe { env::set_var(NAME, "0") };

        let cfg: Result<ServerConfig, _> = Figment::new()
            .merge(Toml::string(include_str!("../../../server/config.toml")))
            .merge(ServerConfigEnvProvider::default())
            .extract();

        // SAFETY: paired with the set above.
        unsafe { env::remove_var(NAME) };
        let cfg = cfg.expect("config with the env override deserializes");
        assert_eq!(cfg.message_bus.connections_max, Some(0));
    }

    #[test]
    #[serial_test::serial]
    fn given_change_log_capacity_env_var_when_loading_should_override_the_default() {
        const NAME: &str = "IGGY_METADATA_CHANGE_LOG_ACTIVITY_CAPACITY";
        assert!(ServerConfig::all_env_var_names().contains(&NAME));
        // SAFETY: `serial_test::serial` keeps other tests off the environment.
        unsafe { env::set_var(NAME, "4096") };

        let cfg: Result<ServerConfig, _> = Figment::new()
            .merge(Toml::string(include_str!("../../../server/config.toml")))
            .merge(ServerConfigEnvProvider::default())
            .extract();

        // SAFETY: paired with the set above.
        unsafe { env::remove_var(NAME) };
        let cfg = cfg.expect("config with the env override deserializes");
        assert_eq!(cfg.metadata.change_log_activity_capacity, 4096);
    }

    /// The config file documents `retention = "0"` as turning deletion by age
    /// off, so the same digits from the environment have to load the same way.
    #[test]
    #[serial_test::serial]
    fn given_a_bare_zero_for_a_duration_env_var_when_loading_should_read_zero() {
        let cfg = load_with_env_vars(&[("IGGY_LOGGING_RETENTION", "0")])
            .expect("config with a bare 0 duration from the environment deserializes");

        assert!(cfg.logging.retention.is_zero());
    }

    #[test]
    #[serial_test::serial]
    fn given_a_bare_byte_count_for_a_size_env_var_when_loading_should_read_bytes() {
        let cfg = load_with_env_vars(&[("IGGY_WEBSOCKET_READ_BUFFER_SIZE", "131072")])
            .expect("config with a bare byte count from the environment deserializes");

        assert_eq!(
            cfg.websocket.read_buffer_size,
            Some(IggyByteSize::from(131_072_u64))
        );
    }

    /// The environment provider hands an all-digit value over as a number,
    /// unless the setting is a `String`, so a setting that parses the same
    /// digits from text has to take the number too. The string lists that also
    /// take one bare value accept any text and are exempt.
    #[test]
    #[serial_test::serial]
    fn given_digits_from_env_for_a_setting_parsing_them_as_text_when_loading_should_accept_them() {
        const ANY_TEXT: &str = "any text";
        let file = Figment::new().merge(Toml::string(include_str!("../../../server/config.toml")));
        let leaves = ServerConfig::env_templates()
            .iter()
            .filter(|template| template.max_elements.is_empty());

        let mut refused = Vec::new();
        for template in leaves {
            for digits in ["0", "1"] {
                if load_with_env_vars(&[(template.env_name, digits)]).is_err()
                    && loads_as_text(&file, template.config_path, digits)
                    && !loads_as_text(&file, template.config_path, ANY_TEXT)
                {
                    refused.push(format!("{}={digits}", template.env_name));
                }
            }
        }

        assert!(
            refused.is_empty(),
            "these settings parse the digits as text but refuse them from the environment: {refused:?}"
        );
    }

    #[test]
    #[serial_test::serial]
    fn given_bare_byte_counts_for_the_read_cache_env_vars_when_loading_should_read_bytes() {
        let cfg = load_with_env_vars(&[
            ("IGGY_TIERED_STORAGE_READ_CACHE_SIZE", "33554432"),
            ("IGGY_TIERED_STORAGE_READ_CACHE_BLOCK_SIZE", "65536"),
            ("IGGY_TIERED_STORAGE_READ_AHEAD", "0"),
        ])
        .expect("config with bare byte counts for the read cache deserializes");

        assert_eq!(cfg.tiered_storage.read_cache_size.as_bytes_u64(), 32 << 20);
        assert_eq!(
            cfg.tiered_storage.read_cache_block_size.as_bytes_u64(),
            64 << 10
        );
        assert_eq!(cfg.tiered_storage.read_ahead.as_bytes_u64(), 0);
        TieredStorageConfig {
            backend: TieredStorageBackend::Fs,
            path: "/var/lib/iggy-tiered".to_owned(),
            ..cfg.tiered_storage
        }
        .validate()
        .expect("a read cache without readahead validates");
    }

    #[test]
    fn given_a_config_file_without_the_partition_skip_key_when_loading_should_place_partitions_on_every_shard()
     {
        const KEY_LINE: &str = "skip_shard_zero_for_partitions = false\n";
        let shipped = include_str!("../../../server/config.toml");
        assert!(shipped.contains(KEY_LINE), "the shipped file sets the key");

        let cfg: ServerConfig = Figment::new()
            .merge(Toml::string(&shipped.replace(KEY_LINE, "")))
            .extract()
            .expect("TOML without the key deserializes");

        assert!(!cfg.cluster.coordinator.skip_shard_zero_for_partitions);
        assert!(
            !ServerConfig::default()
                .cluster
                .coordinator
                .skip_shard_zero_for_partitions
        );
    }

    #[test]
    #[serial_test::serial]
    fn given_partition_skip_env_var_when_loading_should_override_the_file() {
        const NAME: &str = "IGGY_CLUSTER_COORDINATOR_SKIP_SHARD_ZERO_FOR_PARTITIONS";
        let cfg = load_with_env_vars(&[(NAME, "true")])
            .expect("config with the env override deserializes");

        assert!(cfg.cluster.coordinator.skip_shard_zero_for_partitions);
    }

    #[test]
    #[serial_test::serial]
    fn given_client_auth_env_vars_when_loading_should_override_the_file() {
        let cfg = load_with_env_vars(&[
            ("IGGY_TCP_TLS_CLIENT_AUTH_MODE", "required"),
            (
                "IGGY_TCP_TLS_CLIENT_AUTH_CA_FILE",
                "/etc/iggy/client-ca.pem",
            ),
        ])
        .expect("config with the env overrides deserializes");

        assert_eq!(cfg.tcp.tls.client_auth.mode, ClientAuthMode::Required);
        assert_eq!(cfg.tcp.tls.client_auth.ca_file, "/etc/iggy/client-ca.pem");
    }

    #[test]
    fn given_a_config_file_without_the_overload_section_when_loading_should_use_the_defaults() {
        const SECTION_START: &str = "[cluster.overload]\n";
        const SECTION_END: &str = "\n# Shard-0 coordinator placement.";
        let shipped = include_str!("../../../server/config.toml");
        let start = shipped
            .find(SECTION_START)
            .expect("the shipped file has it");
        let end = start
            + shipped[start..]
                .find(SECTION_END)
                .expect("the coordinator section follows it");
        let without = format!("{}{}", &shipped[..start], &shipped[end..]);

        let cfg: ServerConfig = Figment::new()
            .merge(Toml::string(&without))
            .extract()
            .expect("TOML without the section deserializes");

        let overload = cfg.cluster.overload;
        assert_eq!(overload.window.get_duration(), Duration::from_secs(10));
        assert_eq!(overload.ticks_run_percent_min, 70);
        assert_eq!(
            overload.tick_lateness_p99_max.get_duration(),
            Duration::from_millis(250)
        );
        assert_eq!(
            overload.entry_interval.get_duration(),
            Duration::from_secs(30)
        );
        assert_eq!(
            overload.recovery_interval.get_duration(),
            Duration::from_secs(60)
        );
        assert_eq!(
            overload.recovery_tick_lateness_p99_max.get_duration(),
            Duration::from_millis(10)
        );
    }

    #[test]
    #[serial_test::serial]
    fn given_overload_env_vars_when_loading_should_override_the_file() {
        let cfg = load_with_env_vars(&[
            ("IGGY_CLUSTER_OVERLOAD_WINDOW", "0"),
            ("IGGY_CLUSTER_OVERLOAD_TICKS_RUN_PERCENT_MIN", "50"),
            ("IGGY_CLUSTER_OVERLOAD_TICK_LATENESS_P99_MAX", "400 ms"),
            ("IGGY_CLUSTER_OVERLOAD_ENTRY_INTERVAL", "45 s"),
            ("IGGY_CLUSTER_OVERLOAD_RECOVERY_INTERVAL", "2 m"),
            (
                "IGGY_CLUSTER_OVERLOAD_RECOVERY_TICK_LATENESS_P99_MAX",
                "20 ms",
            ),
        ])
        .expect("config with the overload overrides deserializes");

        let overload = cfg.cluster.overload;
        assert!(overload.window.get_duration().is_zero());
        assert_eq!(overload.ticks_run_percent_min, 50);
        assert_eq!(
            overload.tick_lateness_p99_max.get_duration(),
            Duration::from_millis(400)
        );
        assert_eq!(
            overload.entry_interval.get_duration(),
            Duration::from_secs(45)
        );
        assert_eq!(
            overload.recovery_interval.get_duration(),
            Duration::from_secs(120)
        );
        assert_eq!(
            overload.recovery_tick_lateness_p99_max.get_duration(),
            Duration::from_millis(20)
        );
    }

    #[test]
    #[serial_test::serial]
    fn given_replica_link_env_override_when_loading_should_preserve_explicit_count() {
        let config =
            load_with_env_vars(&[("IGGY_CLUSTER_COORDINATOR_REPLICA_CONNECTIONS_PER_PEER", "1")])
                .unwrap();
        assert_eq!(
            config.cluster.coordinator.replica_connections_per_peer,
            Some(1)
        );
    }

    /// The shipped file, like every file written before tiered storage, has
    /// no `[tiered_storage]` table.
    #[test]
    fn given_a_config_file_without_tiered_storage_when_loading_should_turn_tiering_off() {
        let cfg: ServerConfig = Figment::new()
            .merge(Toml::string(include_str!("../../../server/config.toml")))
            .extract()
            .expect("embedded TOML deserializes");

        assert_eq!(cfg.tiered_storage.backend, TieredStorageBackend::None);
        cfg.validate()
            .expect("a config without tiered storage validates");
    }

    #[test]
    #[serial_test::serial]
    fn given_tiered_storage_env_vars_when_loading_should_set_the_section() {
        let vars = [
            ("IGGY_TIERED_STORAGE_BACKEND", "s3"),
            ("IGGY_TIERED_STORAGE_BUCKET", "segments"),
            ("IGGY_TIERED_STORAGE_REGION", "eu-central-1"),
            ("IGGY_TIERED_STORAGE_ACCESS_KEY_ID", "AKIDEXAMPLE"),
            ("IGGY_TIERED_STORAGE_SECRET_ACCESS_KEY", "wJalrXUtnFEMI"),
            ("IGGY_TIERED_STORAGE_PROGRESS_TIMEOUT", "1 m"),
            ("IGGY_TIERED_STORAGE_JOBS_UPLOADS", "5"),
            ("IGGY_TIERED_STORAGE_JOBS_UPLOAD_BYTES", "4 GiB"),
            ("IGGY_TIERED_STORAGE_JOBS_FRESH_UPLOADS", "8"),
            ("IGGY_TIERED_STORAGE_FRESH_UPLOAD_INTERVAL", "25 ms"),
            ("IGGY_TIERED_STORAGE_LONG_TERM_BACKLOG_LIMIT", "512 MiB"),
            ("IGGY_TIERED_STORAGE_FRESH_PENDING_BYTES", "96 MiB"),
            (
                "IGGY_TIERED_STORAGE_FRESH_PARTITION_PENDING_BYTES",
                "24 MiB",
            ),
            ("IGGY_TIERED_STORAGE_ORPHAN_GRACE", "disabled"),
        ];
        let known = ServerConfig::all_env_var_names();
        for (name, value) in vars {
            assert!(known.contains(&name), "{name}");
            // SAFETY: `serial_test::serial` keeps other tests off the environment.
            unsafe { env::set_var(name, value) };
        }

        let cfg: Result<ServerConfig, _> = Figment::new()
            .merge(Toml::string(include_str!("../../../server/config.toml")))
            .merge(ServerConfigEnvProvider::default())
            .extract();

        for (name, _) in vars {
            // SAFETY: paired with the set above.
            unsafe { env::remove_var(name) };
        }
        let cfg = cfg.expect("config with the env overrides deserializes");
        let tiered = &cfg.tiered_storage;
        assert_eq!(tiered.backend, TieredStorageBackend::S3);
        assert_eq!(tiered.bucket, "segments");
        assert_eq!(tiered.region, "eu-central-1");
        assert_eq!(tiered.access_key_id, "AKIDEXAMPLE");
        assert_eq!(tiered.secret_access_key, "wJalrXUtnFEMI");
        assert_eq!(tiered.progress_timeout.get_duration().as_secs(), 60);
        assert_eq!(tiered.jobs.uploads, 5);
        assert_eq!(tiered.jobs.fresh_uploads, 8);
        assert_eq!(tiered.fresh_upload_interval.get_duration().as_millis(), 25);
        assert_eq!(
            tiered.long_term_backlog_limit.as_bytes_u64(),
            512 * 1024 * 1024
        );
        assert_eq!(tiered.fresh_pending_bytes.as_bytes_u64(), 96 * 1024 * 1024);
        assert_eq!(
            tiered.fresh_partition_pending_bytes.as_bytes_u64(),
            24 * 1024 * 1024
        );
        assert!(tiered.orphan_grace.is_zero());
        assert_eq!(
            tiered.jobs.upload_bytes.as_bytes_u64(),
            4 * 1024 * 1024 * 1024
        );
        cfg.validate()
            .expect("an s3 section from the environment validates");
        assert!(!cfg.to_string().contains("wJalrXUtnFEMI"));
    }

    #[test]
    fn given_fresh_pending_bytes_in_the_file_when_loading_should_take_them() {
        let load = |shard: &str, partition: &str| -> ServerConfig {
            Figment::new()
                .merge(Toml::string(include_str!("../../../server/config.toml")))
                .merge(Toml::string(&format!(
                    "[tiered_storage]\nbackend = \"fs\"\npath = \"/var/lib/iggy-tiered\"\n\
                     fresh_pending_bytes = \"{shard}\"\n\
                     fresh_partition_pending_bytes = \"{partition}\"\n"
                )))
                .extract()
                .expect("TOML with fresh pending bytes deserializes")
        };

        let tuned = load("64 MiB", "32 MiB");
        let share_above_cap = load("16 MiB", "32 MiB");

        let tiered = &tuned.tiered_storage;
        assert_eq!(tiered.fresh_pending_bytes.as_bytes_u64(), 64 * 1024 * 1024);
        assert_eq!(
            tiered.fresh_partition_pending_bytes.as_bytes_u64(),
            32 * 1024 * 1024
        );
        tuned
            .validate()
            .expect("a share of 32 MiB under a cap of 64 MiB validates");
        assert!(share_above_cap.validate().is_err());
    }

    #[test]
    #[serial_test::serial]
    fn given_mock_s3_env_vars_when_loading_should_set_the_backend_and_its_latency() {
        let vars = [
            ("IGGY_TIERED_STORAGE_BACKEND", "mock_s3"),
            ("IGGY_TIERED_STORAGE_MOCK_S3_PUT_LATENCY", "30 ms"),
            ("IGGY_TIERED_STORAGE_MOCK_S3_GET_LATENCY", "15 ms"),
            ("IGGY_TIERED_STORAGE_MOCK_S3_OTHER_LATENCY", "5 ms"),
            ("IGGY_TIERED_STORAGE_MOCK_S3_BYTES_PER_SECOND", "100 MiB"),
        ];
        let known = ServerConfig::all_env_var_names();
        for (name, value) in vars {
            assert!(known.contains(&name), "{name}");
            // SAFETY: `serial_test::serial` keeps other tests off the environment.
            unsafe { env::set_var(name, value) };
        }

        let cfg: Result<ServerConfig, _> = Figment::new()
            .merge(Toml::string(include_str!("../../../server/config.toml")))
            .merge(ServerConfigEnvProvider::default())
            .extract();

        for (name, _) in vars {
            // SAFETY: paired with the set above.
            unsafe { env::remove_var(name) };
        }
        let cfg = cfg.expect("config with the env overrides deserializes");
        let tiered = &cfg.tiered_storage;
        assert_eq!(tiered.backend, TieredStorageBackend::MockS3);
        assert_eq!(tiered.mock_s3.put_latency.get_duration().as_millis(), 30);
        assert_eq!(tiered.mock_s3.get_latency.get_duration().as_millis(), 15);
        assert_eq!(tiered.mock_s3.other_latency.get_duration().as_millis(), 5);
        assert_eq!(
            tiered.mock_s3.bytes_per_second.as_bytes_u64(),
            100 * 1024 * 1024
        );
        cfg.validate()
            .expect("a mock_s3 section from the environment validates");
    }

    #[test]
    #[serial_test::serial]
    fn given_gcs_env_vars_when_loading_should_set_the_section_and_a_peer() {
        let vars = [
            ("IGGY_TIERED_STORAGE_BACKEND", "gcs"),
            ("IGGY_TIERED_STORAGE_GCS_BUCKET", "segments"),
            ("IGGY_TIERED_STORAGE_GCS_ENDPOINT", "http://localhost:4443"),
            ("IGGY_TIERED_STORAGE_GCS_AUTH", "none"),
            (
                "IGGY_TIERED_STORAGE_GCS_SERVICE_ACCOUNT_KEY",
                "/etc/iggy/key.json",
            ),
            ("IGGY_GEO_ORIGIN", "dc-a"),
            ("IGGY_GEO_PEERS_0_ORIGIN", "dc-b"),
            ("IGGY_GEO_PEERS_0_BACKEND", "gcs"),
            ("IGGY_GEO_PEERS_0_GCS_BUCKET", "iggy-dc-b"),
        ];
        let known = ServerConfig::all_env_var_names();
        for (name, value) in vars {
            assert!(known.contains(&name), "{name}");
            // SAFETY: `serial_test::serial` keeps other tests off the environment.
            unsafe { env::set_var(name, value) };
        }

        let cfg: Result<ServerConfig, _> = Figment::new()
            .merge(Toml::string(include_str!("../../../server/config.toml")))
            .merge(ServerConfigEnvProvider::default())
            .extract();

        for (name, _) in vars {
            // SAFETY: paired with the set above.
            unsafe { env::remove_var(name) };
        }
        let cfg = cfg.expect("config with the env overrides deserializes");
        let gcs = &cfg.tiered_storage.gcs;
        assert_eq!(cfg.tiered_storage.backend, TieredStorageBackend::Gcs);
        assert_eq!(gcs.bucket, "segments");
        assert_eq!(gcs.endpoint, "http://localhost:4443");
        assert_eq!(gcs.auth, GcsAuth::None);
        assert_eq!(gcs.service_account_key, "/etc/iggy/key.json");
        let [peer] = cfg.geo.peers.as_slice() else {
            panic!("one peer: {}", cfg.geo);
        };
        assert_eq!(peer.backend, TieredStorageBackend::Gcs);
        assert_eq!(peer.gcs.bucket, "iggy-dc-b");
        assert_eq!(peer.gcs.auth, GcsAuth::Auto);
        cfg.validate()
            .expect("a gcs section from the environment validates");
    }

    /// Every file written before geo topics has no `[geo]` table.
    #[test]
    fn given_a_config_file_without_geo_when_loading_should_have_no_origin_or_peers() {
        let cfg: ServerConfig = Figment::new()
            .merge(Toml::string(include_str!("../../../server/config.toml")))
            .extract()
            .expect("embedded TOML deserializes");

        assert_eq!(cfg.geo.origin, "");
        assert!(cfg.geo.peers.is_empty());
        assert_eq!(cfg.geo.tombstone_grace.get_duration().as_secs(), 24 * 3600);
        assert_eq!(
            cfg.geo.long_term_rewrite_max_interval.get_duration(),
            Duration::from_secs(10)
        );
        cfg.validate().expect("a config without geo validates");
    }

    #[test]
    fn given_a_long_term_rewrite_max_interval_in_the_file_when_loading_should_take_it() {
        let load = |value: &str| -> ServerConfig {
            Figment::new()
                .merge(Toml::string(include_str!("../../../server/config.toml")))
                .merge(Toml::string(&format!(
                    "[geo]\nlong_term_rewrite_max_interval = \"{value}\"\n"
                )))
                .extract()
                .expect("TOML with a rewrite ceiling deserializes")
        };

        let tuned = load("2 s");
        let too_short = load("500 ms");

        assert_eq!(
            tuned.geo.long_term_rewrite_max_interval.get_duration(),
            Duration::from_secs(2)
        );
        tuned.validate().expect("a ceiling of 2 s validates");
        assert!(too_short.validate().is_err());
    }

    #[test]
    fn given_peers_in_the_file_when_loading_should_keep_a_copy_only_of_those_that_ask() {
        let cfg: ServerConfig = Figment::new()
            .merge(Toml::string(include_str!("../../../server/config.toml")))
            .merge(Toml::string(
                "[geo]\norigin = \"dc-a\"\n\
                 [[geo.peers]]\norigin = \"dc-b\"\nbackend = \"fs\"\npath = \"/mnt/dc-b\"\n\
                 keep_copy = true\n\
                 [[geo.peers]]\norigin = \"dc-c\"\nbackend = \"fs\"\npath = \"/mnt/dc-c\"\n",
            ))
            .extract()
            .expect("TOML with two peers deserializes");

        let kept: Vec<_> = cfg
            .geo
            .peers
            .iter()
            .map(|peer| (peer.origin.as_str(), peer.keep_copy))
            .collect();
        assert_eq!(kept, [("dc-b", true), ("dc-c", false)]);
        assert!(cfg.geo.peers[0].to_string().contains("keep_copy: true"));
        cfg.validate().expect("a peer that keeps a copy validates");
    }

    #[test]
    #[serial_test::serial]
    fn given_keep_copy_in_the_env_when_loading_should_keep_a_copy_of_that_peer() {
        let vars = [
            ("IGGY_GEO_ORIGIN", "dc-a"),
            ("IGGY_GEO_PEERS_0_ORIGIN", "dc-b"),
            ("IGGY_GEO_PEERS_0_BACKEND", "fs"),
            ("IGGY_GEO_PEERS_0_PATH", "/mnt/dc-b"),
            ("IGGY_GEO_PEERS_0_KEEP_COPY", "true"),
        ];
        let known = ServerConfig::all_env_var_names();
        for (name, value) in vars {
            assert!(known.contains(&name), "{name}");
            // SAFETY: `serial_test::serial` keeps other tests off the environment.
            unsafe { env::set_var(name, value) };
        }

        let cfg: Result<ServerConfig, _> = Figment::new()
            .merge(Toml::string(include_str!("../../../server/config.toml")))
            .merge(ServerConfigEnvProvider::default())
            .extract();

        for (name, _) in vars {
            // SAFETY: paired with the set above.
            unsafe { env::remove_var(name) };
        }
        let cfg = cfg.expect("config with the env overrides deserializes");
        let [peer] = cfg.geo.peers.as_slice() else {
            panic!("one peer: {}", cfg.geo);
        };
        assert!(peer.keep_copy);
        cfg.validate().expect("a peer that keeps a copy validates");
    }

    #[test]
    fn given_keep_copy_topics_in_the_file_when_loading_should_copy_only_those() {
        let load = |peer: &str| -> ServerConfig {
            Figment::new()
                .merge(Toml::string(include_str!("../../../server/config.toml")))
                .merge(Toml::string(&format!(
                    "[geo]\norigin = \"dc-a\"\n\
                     [[geo.peers]]\norigin = \"dc-b\"\nbackend = \"fs\"\npath = \"/mnt/dc-b\"\n\
                     {peer}"
                )))
                .extract()
                .expect("TOML with a peer deserializes")
        };

        let listed = load("keep_copy = true\nkeep_copy_topics = [\"orders/eu\", \"billing/*\"]\n");
        let without_keep_copy = load("keep_copy_topics = [\"orders/eu\"]\n");
        let wildcard_stream = load("keep_copy = true\nkeep_copy_topics = [\"*/eu\"]\n");

        let peer = &listed.geo.peers[0];
        assert_eq!(peer.keep_copy_topics, ["orders/eu", "billing/*"]);
        let topics = peer.copied_topics().expect("the peer keeps a copy");
        assert!(topics.holds("orders", "eu"));
        assert!(topics.holds("billing", "refunds"));
        assert!(!topics.holds("orders", "us"));
        listed.validate().expect("a listed selection validates");
        assert!(without_keep_copy.validate().is_err());
        assert!(wildcard_stream.validate().is_err());
    }

    #[test]
    #[serial_test::serial]
    fn given_a_link_in_the_env_when_loading_should_dial_that_peer() {
        let vars = [
            ("IGGY_GEO_ORIGIN", "dc-a"),
            ("IGGY_GEO_PEERS_0_ORIGIN", "dc-b"),
            (
                "IGGY_GEO_PEERS_0_LINK_ADDRESSES",
                r#"["dc-b-1.example.com:8090","dc-b-2.example.com:8090"]"#,
            ),
            ("IGGY_GEO_PEERS_0_LINK_USERNAME", "link"),
            ("IGGY_GEO_PEERS_0_LINK_PASSWORD", "linkPasswordExample"),
            ("IGGY_GEO_PEERS_0_LINK_TOKEN", "linkTokenExample"),
            ("IGGY_GEO_PEERS_0_LINK_CONNECT_TIMEOUT", "2 s"),
            ("IGGY_GEO_PEERS_0_LINK_REQUEST_TIMEOUT", "20 s"),
            ("IGGY_GEO_PEERS_0_LINK_TLS_ENABLED", "true"),
            ("IGGY_GEO_PEERS_0_LINK_TLS_CA_FILE", "/etc/iggy/dc-b-ca.pem"),
            ("IGGY_GEO_PEERS_0_LINK_TLS_DOMAIN", "dc-b.example.com"),
            (
                "IGGY_GEO_PEERS_0_LINK_ACCEPT_SUCCESSOR_UID",
                "0123456789abcdef0011223344556677",
            ),
            ("IGGY_GEO_LINK_READ_WAIT", "2 s"),
            ("IGGY_GEO_LINK_READ_BYTES", "8 MiB"),
            ("IGGY_GEO_LINK_PARTITION_READ_BYTES", "512 KiB"),
            ("IGGY_GEO_LINK_PARTITIONS_PER_READ", "64"),
            ("IGGY_GEO_LINK_READS_IN_FLIGHT", "8"),
            ("IGGY_GEO_LINK_POSITION_INTERVAL", "500 ms"),
            ("IGGY_GEO_LINK_HOLD_MAX_AGE", "3 days"),
            ("IGGY_GEO_LINK_HOLD_MAX_SIZE", "50 GiB"),
        ];
        let known = ServerConfig::all_env_var_names();
        for (name, value) in vars {
            assert!(known.contains(&name), "{name}");
            // SAFETY: `serial_test::serial` keeps other tests off the environment.
            unsafe { env::set_var(name, value) };
        }
        let secrets = ServerConfig::secret_env_names();

        let cfg: Result<ServerConfig, _> = Figment::new()
            .merge(Toml::string(include_str!("../../../server/config.toml")))
            .merge(ServerConfigEnvProvider::default())
            .extract();

        for (name, _) in vars {
            // SAFETY: paired with the set above.
            unsafe { env::remove_var(name) };
        }
        let cfg = cfg.expect("config with the env overrides deserializes");
        let [peer] = cfg.geo.peers.as_slice() else {
            panic!("one peer: {}", cfg.geo);
        };
        assert!(peer.has_link() && !peer.has_store());
        let link = &peer.link;
        assert_eq!(
            link.addresses,
            ["dc-b-1.example.com:8090", "dc-b-2.example.com:8090"]
        );
        assert_eq!(link.username, "link");
        assert_eq!(link.password, "linkPasswordExample");
        assert_eq!(link.token, "linkTokenExample");
        assert_eq!(link.connect_timeout.get_duration(), Duration::from_secs(2));
        assert_eq!(link.request_timeout.get_duration(), Duration::from_secs(20));
        assert!(link.tls.enabled);
        assert_eq!(link.tls.ca_file, "/etc/iggy/dc-b-ca.pem");
        assert_eq!(link.tls.domain, "dc-b.example.com");
        assert_eq!(
            link.accepted_successor_uid(),
            Some(0x0123_4567_89ab_cdef_0011_2233_4455_6677)
        );
        assert_eq!(
            cfg.geo.link_read_wait.get_duration(),
            Duration::from_secs(2)
        );
        assert_eq!(cfg.geo.link_read_bytes.as_bytes_u64(), 8 << 20);
        assert_eq!(cfg.geo.link_partition_read_bytes.as_bytes_u64(), 512 << 10);
        assert_eq!(cfg.geo.link_partitions_per_read, 64);
        assert_eq!(cfg.geo.link_reads_in_flight, 8);
        assert_eq!(
            cfg.geo.link_position_interval.get_duration(),
            Duration::from_millis(500)
        );
        assert_eq!(
            cfg.geo.link_hold_max_age.get_duration(),
            Duration::from_hours(3 * 24)
        );
        assert_eq!(cfg.geo.link_hold_max_size.as_bytes_u64(), 50 << 30);
        for secret in [
            "IGGY_GEO_PEERS_0_LINK_PASSWORD",
            "IGGY_GEO_PEERS_0_LINK_TOKEN",
        ] {
            assert!(secrets.contains(&secret), "{secret} is a secret");
        }
        assert!(!secrets.contains(&"IGGY_GEO_PEERS_0_LINK_USERNAME"));
        cfg.validate()
            .expect("a peer with only a link validates, with no tiered storage tuning to check");
    }

    #[test]
    #[serial_test::serial]
    fn given_keep_copy_topics_in_the_env_when_loading_should_copy_only_those() {
        let vars = [
            ("IGGY_GEO_ORIGIN", "dc-a"),
            ("IGGY_GEO_PEERS_0_ORIGIN", "dc-b"),
            ("IGGY_GEO_PEERS_0_BACKEND", "fs"),
            ("IGGY_GEO_PEERS_0_PATH", "/mnt/dc-b"),
            ("IGGY_GEO_PEERS_0_KEEP_COPY", "true"),
            (
                "IGGY_GEO_PEERS_0_KEEP_COPY_TOPICS",
                r#"["orders/eu","billing/*"]"#,
            ),
        ];
        let known = ServerConfig::all_env_var_names();
        for (name, value) in vars {
            assert!(known.contains(&name), "{name}");
            // SAFETY: `serial_test::serial` keeps other tests off the environment.
            unsafe { env::set_var(name, value) };
        }

        let cfg: Result<ServerConfig, _> = Figment::new()
            .merge(Toml::string(include_str!("../../../server/config.toml")))
            .merge(ServerConfigEnvProvider::default())
            .extract();

        for (name, _) in vars {
            // SAFETY: paired with the set above.
            unsafe { env::remove_var(name) };
        }
        let cfg = cfg.expect("config with the env overrides deserializes");
        let [peer] = cfg.geo.peers.as_slice() else {
            panic!("one peer: {}", cfg.geo);
        };
        assert_eq!(peer.keep_copy_topics, ["orders/eu", "billing/*"]);
        cfg.validate().expect("a listed selection validates");
    }

    #[test]
    #[serial_test::serial]
    fn given_recover_link_env_vars_when_loading_should_set_a_link_that_only_the_recovery_dials() {
        let vars = [
            ("IGGY_GEO_ORIGIN", "dc-a"),
            (
                "IGGY_GEO_RECOVER_CLUSTER_UID",
                "0000000000000000000000000000000a",
            ),
            ("IGGY_GEO_RECOVER_LINKS_0_ORIGIN", "dc-q"),
            (
                "IGGY_GEO_RECOVER_LINKS_0_LINK_ADDRESSES",
                r#"["dc-q-1.example.com:8090"]"#,
            ),
            (
                "IGGY_GEO_RECOVER_LINKS_0_LINK_TOKEN",
                "recoverLinkTokenExample",
            ),
            ("IGGY_GEO_RECOVER_LINKS_0_LINK_TLS_ENABLED", "true"),
        ];
        let known = ServerConfig::all_env_var_names();
        for (name, value) in vars {
            assert!(known.contains(&name), "{name}");
            // SAFETY: `serial_test::serial` keeps other tests off the environment.
            unsafe { env::set_var(name, value) };
        }

        let cfg: Result<ServerConfig, _> = Figment::new()
            .merge(Toml::string(include_str!("../../../server/config.toml")))
            .merge(ServerConfigEnvProvider::default())
            .extract();

        for (name, _) in vars {
            // SAFETY: paired with the set above.
            unsafe { env::remove_var(name) };
        }
        let cfg = cfg.expect("config with the env overrides deserializes");
        let [entry] = cfg.geo.active_recover_links() else {
            panic!("one recover link: {}", cfg.geo);
        };
        assert_eq!(entry.origin, "dc-q");
        assert_eq!(entry.link.addresses, ["dc-q-1.example.com:8090"]);
        assert_eq!(entry.link.token, "recoverLinkTokenExample");
        assert!(entry.link.tls.enabled);
        assert!(cfg.geo.peers.is_empty());
        cfg.validate()
            .expect("a recover link from the environment validates");
        assert!(!cfg.to_string().contains("recoverLinkTokenExample"));
        assert!(
            ServerConfig::secret_env_names().contains(&"IGGY_GEO_RECOVER_LINKS_0_LINK_TOKEN"),
            "the token is a secret"
        );
        assert!(
            !known.contains(&"IGGY_GEO_RECOVER_LINKS_16_ORIGIN"),
            "env overrides stop at geo::MAX_RECOVER_LINKS"
        );
    }

    #[test]
    #[serial_test::serial]
    fn given_geo_env_vars_when_loading_should_set_the_origin_and_a_peer() {
        let vars = [
            ("IGGY_GEO_ORIGIN", "dc-a"),
            ("IGGY_GEO_TOMBSTONE_GRACE", "2 h"),
            ("IGGY_GEO_LONG_TERM_REWRITE_MAX_INTERVAL", "3 s"),
            ("IGGY_GEO_PEERS_0_ORIGIN", "dc-b"),
            ("IGGY_GEO_PEERS_0_BACKEND", "s3"),
            ("IGGY_GEO_PEERS_0_BUCKET", "iggy-dc-b"),
            ("IGGY_GEO_PEERS_0_REGION", "us-east-1"),
            ("IGGY_GEO_PEERS_0_URL_STYLE", "path"),
            ("IGGY_GEO_PEERS_0_ACCESS_KEY_ID", "AKIDPEEREXAMPLE"),
            ("IGGY_GEO_PEERS_0_SECRET_ACCESS_KEY", "peerSecretKeyExample"),
            (
                "IGGY_GEO_PEERS_0_ROLE_ARN",
                "arn:aws:iam::210987654321:role/iggy-geo-reader",
            ),
            ("IGGY_GEO_PEERS_0_EXTERNAL_ID", "dc-a-reads-dc-b"),
        ];
        let known = ServerConfig::all_env_var_names();
        for (name, value) in vars {
            assert!(known.contains(&name), "{name}");
            // SAFETY: `serial_test::serial` keeps other tests off the environment.
            unsafe { env::set_var(name, value) };
        }

        let cfg: Result<ServerConfig, _> = Figment::new()
            .merge(Toml::string(include_str!("../../../server/config.toml")))
            .merge(ServerConfigEnvProvider::default())
            .extract();

        for (name, _) in vars {
            // SAFETY: paired with the set above.
            unsafe { env::remove_var(name) };
        }
        let cfg = cfg.expect("config with the env overrides deserializes");
        assert_eq!(cfg.geo.origin, "dc-a");
        assert_eq!(cfg.geo.tombstone_grace.get_duration().as_secs(), 2 * 3600);
        assert_eq!(
            cfg.geo.long_term_rewrite_max_interval.get_duration(),
            Duration::from_secs(3)
        );
        let [peer] = cfg.geo.peers.as_slice() else {
            panic!("one peer: {}", cfg.geo);
        };
        assert_eq!(peer.origin, "dc-b");
        assert_eq!(peer.backend, TieredStorageBackend::S3);
        assert_eq!(peer.bucket, "iggy-dc-b");
        assert_eq!(peer.region, "us-east-1");
        assert_eq!(peer.prefix, "iggy", "the default prefix");
        assert_eq!(peer.url_style, S3UrlStyle::Path);
        assert_eq!(peer.access_key_id, "AKIDPEEREXAMPLE");
        assert_eq!(peer.secret_access_key, "peerSecretKeyExample");
        assert_eq!(
            peer.role_arn,
            "arn:aws:iam::210987654321:role/iggy-geo-reader"
        );
        assert_eq!(peer.external_id, "dc-a-reads-dc-b");
        assert!(!peer.keep_copy, "a peer keeps no copy unless it asks");
        cfg.validate()
            .expect("a geo section from the environment validates");
        assert!(!cfg.to_string().contains("peerSecretKeyExample"));
        assert!(!cfg.to_string().contains("dc-a-reads-dc-b"));
        assert!(
            !known.contains(&"IGGY_GEO_PEERS_16_ORIGIN"),
            "env overrides stop at geo::MAX_PEERS"
        );
    }

    #[test]
    fn given_peers_and_bad_tuning_without_a_backend_when_validating_should_refuse() {
        let mut cfg = ServerConfig::default();
        cfg.tiered_storage.max_attempts = 0;
        assert!(cfg.validate().is_ok(), "no peer takes the tuning");

        cfg.geo.origin = "dc-a".to_owned();
        cfg.geo.peers.push(GeoPeerConfig {
            origin: "dc-b".to_owned(),
            backend: TieredStorageBackend::Fs,
            path: "/mnt/dc-b".to_owned(),
            ..GeoPeerConfig::default()
        });

        assert!(cfg.validate().is_err());
    }

    /// The shipped file sets `[ipc]`, so the table is taken out to stand for a
    /// file written before the section.
    #[test]
    fn given_a_config_file_without_ipc_when_loading_should_turn_the_link_on() {
        let cfg: ServerConfig = Figment::from(Serialized::defaults(shipped_without_ipc()))
            .extract()
            .expect("a file without [ipc] deserializes");

        assert!(cfg.ipc.enabled);
        assert_eq!(cfg.ipc.chunk_size.as_bytes_u64(), 64 * 1024);
        cfg.validate().expect("a config without ipc validates");
    }

    #[test]
    fn given_a_partial_ipc_table_when_loading_should_default_the_other_keys() {
        let cfg: ServerConfig = Figment::from(Serialized::defaults(shipped_without_ipc()))
            .merge(Toml::string("[ipc]\nchunk_size = \"128 KiB\"\n"))
            .extract()
            .expect("a partial [ipc] table deserializes");

        assert!(cfg.ipc.enabled);
        assert_eq!(cfg.ipc.chunk_size.as_bytes_u64(), 128 * 1024);
    }

    #[test]
    fn given_an_unknown_ipc_key_when_loading_should_refuse() {
        let cfg: Result<ServerConfig, _> = Figment::new()
            .merge(Toml::string(include_str!("../../../server/config.toml")))
            .merge(Toml::string("[ipc]\nchunk_count = 8\n"))
            .extract();

        assert!(cfg.is_err());
    }

    #[test]
    #[serial_test::serial]
    fn given_ipc_env_vars_when_loading_should_override_the_file() {
        let cfg = load_with_env_vars(&[
            ("IGGY_IPC_ENABLED", "false"),
            ("IGGY_IPC_CHUNK_SIZE", "128 KiB"),
        ])
        .expect("config with the ipc env overrides deserializes");

        assert!(!cfg.ipc.enabled);
        assert_eq!(cfg.ipc.chunk_size.as_bytes_u64(), 128 * 1024);
        cfg.validate().expect("the ipc env overrides validate");
    }

    #[test]
    fn default_impl_validates() {
        let cfg = ServerConfig::default();
        cfg.validate().expect("Default impl validates");
    }

    #[test]
    fn env_prefix_is_iggy() {
        assert_eq!(ServerConfig::ENV_PREFIX, "IGGY_");
    }

    #[test]
    fn data_root_uses_fixed_stream_topic_and_partition_directories() {
        let config = ServerConfig {
            path: "/var/lib/iggy".to_owned(),
            ..ServerConfig::default()
        };
        assert_eq!(
            config.get_partition_path(1, 2, 3),
            "/var/lib/iggy/streams/1/topics/2/partitions/3"
        );
        assert!(!ServerConfig::all_env_var_names().contains(&"IGGY_PARTITION_PATH"));
    }

    #[test]
    fn all_env_var_names_include_message_bus_section() {
        let names = ServerConfig::all_env_var_names();
        assert!(
            names.iter().any(|n| n.starts_with("IGGY_MESSAGE_BUS_")),
            "expected at least one IGGY_MESSAGE_BUS_* env var, got: {names:?}"
        );
    }

    #[test]
    #[serial_test::serial]
    fn env_provider_accepts_server_process_env_vars() {
        for name in server_process_env_vars() {
            // SAFETY: the race is process-wide, not per key: `set_var` is unsound
            // against any concurrent environment access. `serial_test::serial` on
            // this test is what prevents that.
            unsafe { env::set_var(name, "1") };
        }

        let data = ServerConfigEnvProvider::default().data();

        for name in server_process_env_vars() {
            // SAFETY: paired with the set above.
            unsafe { env::remove_var(name) };
        }

        // The provider holds no scan of its own, so the typed provider's
        // debug_assert! stays quiet. A panic above is one failure this test
        // guards, and one of these names reaching the map is the other.
        let data = data.expect("the server env provider must accept every process variable");
        let profile = data.get(&Profile::default()).expect("no default profile");
        assert!(
            profile.is_empty(),
            "none of these variables is a config value, so none of them may reach the map: {profile:?}"
        );
    }

    #[test]
    fn server_process_env_vars_include_every_scan_only_name() {
        let process_names = server_process_env_vars().collect::<std::collections::HashSet<_>>();
        for name in [
            "IGGY_REQUIRE_DIRECT_IO",
            "IGGY_TEST_VERBOSE",
            "IGGY_TEST_CLUSTER_NODES",
            "IGGY_TEST_CLEANUP_DISABLED",
            "IGGY_CI_BUILD",
            "IGGY_HOME",
            "IGGY_USERNAME",
            "IGGY_PASSWORD",
        ] {
            assert!(
                process_names.contains(name),
                "missing scan-only name {name}"
            );
        }
        assert!(
            SERVER_RUNTIME_ENV_VARS
                .iter()
                .all(|name| !SERVER_SCAN_ONLY_ENV_VARS.contains(name)),
            "advertised and scan-only env vars must stay disjoint"
        );
    }

    /// Loads the embedded config with `vars` set. Callers must be
    /// `serial_test::serial`.
    fn load_with_env_vars(vars: &[(&str, &str)]) -> Result<ServerConfig, Box<figment::Error>> {
        let known = ServerConfig::all_env_var_names();
        for (name, value) in vars {
            assert!(known.contains(name), "{name}");
            // SAFETY: `serial_test::serial` on every caller keeps other tests
            // off the environment.
            unsafe { env::set_var(name, value) };
        }

        let cfg = Figment::new()
            .merge(Toml::string(include_str!("../../../server/config.toml")))
            .merge(ServerConfigEnvProvider::default())
            .extract()
            .map_err(Box::new);

        for (name, _) in vars {
            // SAFETY: paired with the set above.
            unsafe { env::remove_var(name) };
        }
        cfg
    }

    /// Whether `file` deserializes with `text` written as a string at `path`,
    /// the form the environment produces for digits only in a `String` setting.
    fn loads_as_text(file: &Figment, path: &str, text: &str) -> bool {
        file.clone()
            .merge(Serialized::default(path, text))
            .extract::<ServerConfig>()
            .is_ok()
    }

    /// The shipped file as a table, with `[ipc]` taken out.
    fn shipped_without_ipc() -> Dict {
        let mut shipped: Dict = Figment::new()
            .merge(Toml::string(include_str!("../../../server/config.toml")))
            .extract()
            .expect("embedded TOML is a table");
        assert!(
            shipped.remove("ipc").is_some(),
            "the shipped file sets [ipc]"
        );
        shipped
    }

    #[test]
    fn given_unknown_oidc_variable_when_starting_a_release_build_should_refuse_and_name_the_file_key()
     {
        let provider = ServerConfig::config_provider("nonexistent-config.toml");
        let refusal = |name| provider.refusal_of_unknown_env_name(name, false);

        for name in [
            "IGGY_HTTP_OIDC_REQUIRED_CLAIMS",
            "IGGY_HTTP_OIDC_REQUIRED_CLAIMS_HD",
        ] {
            let message = refusal(name).expect("an ignored restriction must stop the boot");
            assert!(
                message.contains("'http.oidc.required_claims' can only be set in the config file"),
                "{message}"
            );
        }
        assert_eq!(
            refusal("IGGY_HTTP_OIDC_UNKNOWN").as_deref(),
            Some("Unset it to boot.")
        );
        assert_eq!(refusal("IGGY_HTTP_UNKNOWN"), None);
    }

    #[test]
    #[serial_test::serial]
    fn given_digits_in_oidc_text_variables_when_loading_should_keep_leading_zeros() {
        let config = load_with_env_vars(&[
            ("IGGY_HTTP_OIDC_DISPLAY_NAME", "007"),
            ("IGGY_HTTP_OIDC_CLIENT_ID", "007"),
            ("IGGY_HTTP_OIDC_CLIENT_SECRET", "007"),
            ("IGGY_HTTP_OIDC_USERNAME_CLAIM", "007"),
            ("IGGY_HTTP_OIDC_SCOPES", r#"["openid","007", true]"#),
        ])
        .expect("digits are text in these keys");
        let oidc = config.http.oidc;
        assert_eq!(oidc.display_name, "007");
        assert_eq!(oidc.client_id, "007");
        assert_eq!(oidc.client_secret, "007");
        assert_eq!(oidc.username_claim, "007");
        assert_eq!(oidc.scopes, ["openid", "007", "true"]);
    }

    #[test]
    fn given_file_only_keys_when_listing_variables_should_have_none_for_them() {
        let names = ServerConfig::all_env_var_names();
        for key in SERVER_FILE_ONLY_KEYS {
            let name = format!("IGGY_{}", key.replace('.', "_").to_uppercase());
            assert!(!names.contains(&name.as_str()), "{key} has a variable");
        }
    }
}
