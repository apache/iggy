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

use configs::{ConfigEnv, DisplayFromStrOrNumber};
use iggy_common::{IggyByteSize, IggyDuration};
use serde::{Deserialize, Serialize};
use serde_with::serde_as;
use server_common::MemoryPoolSettings;
use server_common::log::{TelemetryEndpointSettings, TelemetrySettings};
use std::time::Duration;

pub use server_common::log::TelemetryTransport;

/// Configuration for the memory pool.
#[derive(Debug, Deserialize, Serialize, Clone, ConfigEnv)]
pub struct MemoryPoolConfig {
    /// Serve message buffers from the pool.
    pub enabled: bool,
    /// Memory budget of the pool, a multiple of 4096 and at least 512 MiB.
    /// The pool allocates buffers on demand, and a buffer past the budget
    /// comes from outside the pool.
    #[config_env(leaf)]
    pub size: IggyByteSize,
    /// Most buffers that each of the 28 size buckets holds, a power of two
    /// and at least 128.
    pub bucket_capacity: u32,
}

impl From<&MemoryPoolConfig> for MemoryPoolSettings {
    fn from(config: &MemoryPoolConfig) -> Self {
        Self {
            enabled: config.enabled,
            size: config.size,
            bucket_capacity: config.bucket_capacity,
        }
    }
}

/// The `[data_maintenance]` section: background cleanup of stored data.
#[serde_as]
#[derive(Debug, Default, Deserialize, Serialize, Clone, ConfigEnv)]
pub struct DataMaintenanceConfig {
    /// The segment cleaner of message data.
    pub messages: MessagesMaintenanceConfig,
}

/// The `[data_maintenance.messages]` section: the segment cleaner.
#[serde_as]
#[derive(Debug, Deserialize, Serialize, Clone, ConfigEnv)]
pub struct MessagesMaintenanceConfig {
    /// Run the cleaner. Per partition, it deletes the oldest sealed segments
    /// of topics with a finite `message_expiry` or `max_topic_size`.
    pub cleaner_enabled: bool,
    /// Time between two cleaner runs.
    #[config_env(leaf)]
    #[serde_as(as = "DisplayFromStrOrNumber")]
    pub interval: IggyDuration,
}

/// The `[personal_access_token]` section.
#[derive(Debug, Deserialize, Serialize, Clone, ConfigEnv)]
pub struct PersonalAccessTokenConfig {
    /// Most active personal access tokens that one user can hold.
    pub max_tokens_per_user: u32,
    /// The task that deletes expired tokens.
    pub cleaner: PersonalAccessTokenCleanerConfig,
}

/// The `[personal_access_token.cleaner]` section.
#[serde_as]
#[derive(Debug, Deserialize, Serialize, Clone, ConfigEnv)]
pub struct PersonalAccessTokenCleanerConfig {
    /// Delete expired tokens periodically.
    pub enabled: bool,
    /// Time between two cleaner runs.
    #[config_env(leaf)]
    #[serde_as(as = "DisplayFromStrOrNumber")]
    pub interval: IggyDuration,
}

/// The `[heartbeat]` section: client liveness and the session timeout.
#[serde_as]
#[derive(Debug, Deserialize, Serialize, Clone, ConfigEnv)]
pub struct HeartbeatConfig {
    /// Check client heartbeats. A connection that sends nothing for
    /// [`Self::session_timeout`] stops renewing its session. When false, an
    /// open connection keeps its session however long it stays silent.
    pub enabled: bool,
    /// Expected time between two client heartbeats. 1.2 times this value is
    /// the session timeout, with or without heartbeat checks.
    #[config_env(leaf)]
    #[serde_as(as = "DisplayFromStrOrNumber")]
    pub interval: IggyDuration,
}

impl HeartbeatConfig {
    // Integer 6/5 rather than `mul_f64`, which panics on an absurd interval.
    const SESSION_TIMEOUT_NUMERATOR: u32 = 6;
    const SESSION_TIMEOUT_DENOMINATOR: u32 = 5;

    /// The session timeout, 1.2 x `interval`. With heartbeat checks on, a
    /// connection silent this long stops renewing its session. With or without
    /// checks, the metadata primary ends a session that no server renewed for
    /// this long.
    #[must_use]
    pub fn session_timeout(&self) -> Duration {
        self.interval
            .get_duration()
            .saturating_mul(Self::SESSION_TIMEOUT_NUMERATOR)
            / Self::SESSION_TIMEOUT_DENOMINATOR
    }
}

/// The `[consumer_group]` section: rebalancing and session reports.
#[serde_as]
#[derive(Debug, Deserialize, Serialize, Clone, ConfigEnv)]
#[serde(default)]
pub struct ConsumerGroupConfig {
    /// Longest time a partition stays in pending revocation before the
    /// server moves it to the target member by force.
    #[config_env(leaf)]
    #[serde_as(as = "DisplayFromStrOrNumber")]
    pub rebalancing_timeout: IggyDuration,
    /// Time between two session reports from one server to the others,
    /// nonzero. The reports run even when client heartbeat checks are off.
    #[config_env(leaf)]
    #[serde_as(as = "DisplayFromStrOrNumber")]
    pub heartbeat_interval: IggyDuration,
}

/// The `[telemetry]` section: OpenTelemetry export.
#[derive(Debug, Deserialize, Serialize, Clone, ConfigEnv)]
pub struct TelemetryConfig {
    /// Export logs and traces.
    pub enabled: bool,
    /// Service name attached to the exported data.
    pub service_name: String,
    /// The log exporter.
    pub logs: TelemetryLogsConfig,
    /// The trace exporter.
    pub traces: TelemetryTracesConfig,
}

/// The `[telemetry.logs]` section: the OpenTelemetry log exporter.
#[derive(Debug, Deserialize, Serialize, Clone, ConfigEnv)]
pub struct TelemetryLogsConfig {
    /// Protocol of the exporter, `grpc` or `http`.
    #[config_env(leaf)]
    pub transport: TelemetryTransport,
    /// URL of the collector that receives the logs.
    pub endpoint: String,
}

/// The `[telemetry.traces]` section: the OpenTelemetry trace exporter.
#[derive(Debug, Deserialize, Serialize, Clone, ConfigEnv)]
pub struct TelemetryTracesConfig {
    /// Protocol of the exporter, `grpc` or `http`.
    #[config_env(leaf)]
    pub transport: TelemetryTransport,
    /// URL of the collector that receives the traces.
    pub endpoint: String,
}

impl From<&TelemetryConfig> for TelemetrySettings {
    fn from(config: &TelemetryConfig) -> Self {
        Self {
            enabled: config.enabled,
            service_name: config.service_name.clone(),
            logs: TelemetryEndpointSettings {
                transport: config.logs.transport,
                endpoint: config.logs.endpoint.clone(),
            },
            traces: TelemetryEndpointSettings {
                transport: config.traces.transport,
                endpoint: config.traces.endpoint.clone(),
            },
        }
    }
}
