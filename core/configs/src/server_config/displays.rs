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

//! `Display` impls for the sections this module owns.
//!
//! Sections drawn from [`crate::common`] pick up [`Display`] from
//! [`crate::displays`]; this module only adds the top-level
//! [`ServerConfig`] formatter, the [`MessageBusConfig`] section
//! formatter, and the `Debug` impls that keep cluster secrets unprinted.

use super::cluster::{ClusterAuthConfig, ClusterJoinConfig};
use super::external_auth::{ExternalAuthConfig, ExternalAuthCredentialType};
use super::message_bus::MessageBusConfig;
use super::metadata::MetadataConfig;
use super::partition::PartitionConfig;
use super::quic::{QuicCertificateConfig, QuicConfig};
use super::server::ServerConfig;
use super::tcp::{TcpConfig, TcpTlsClientAuthConfig, TcpTlsConfig};
use std::fmt::{Debug, Display, Formatter};

impl Display for ServerConfig {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{{ consumer_group: {}, data_maintenance: {}, \
             heartbeat: {}, path: {}, runtime: {{ path: {} }}, logging: {}, \
             encryption: {}, memory_pool: {:?}, sharding: {:?}, \
             quic: {}, tcp: {}, http: {}, telemetry: {}, \
             metadata: {}, message_bus: {}, partition: {}, external_auth: {}, \
             tiered_storage: {}, geo: {}, ipc: {} }}",
            self.consumer_group,
            self.data_maintenance,
            self.heartbeat,
            self.path,
            self.runtime.path,
            self.logging,
            self.encryption,
            self.memory_pool,
            self.sharding,
            self.quic,
            self.tcp,
            self.http,
            self.telemetry,
            self.metadata,
            self.message_bus,
            self.partition,
            self.external_auth,
            self.tiered_storage,
            self.geo,
            self.ipc,
        )
    }
}

impl Display for PartitionConfig {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{{ wal_bytes_max: {}, wal_group_commit_delay_micros: {}, disk_io: {}, validate_checksum: {}, prepare_queue_depth: {}, dedup_clients_max: {}, consumer_offsets_max: {}, \
             offset_reservation_lease: {}, \
             evicted_ring_capacity: {}, evicted_ring_bytes_max: {}, \
             journal_memory_node_bytes_max: {}, \
             checkpoint_idle_delay: {}, checkpoint_max_delay: {}, \
             wal_reload_node_bytes_max: {}, \
             transfer_served_cache_bytes_max: {}, transfer_artifact_bytes_max: {} }}",
            self.wal_bytes_max,
            self.wal_group_commit_delay_micros,
            self.disk_io,
            self.validate_checksum,
            self.prepare_queue_depth,
            self.dedup_clients_max,
            self.consumer_offsets_max,
            self.offset_reservation_lease,
            self.evicted_ring_capacity,
            self.evicted_ring_bytes_max,
            self.journal_memory_node_bytes_max,
            self.checkpoint_idle_delay,
            self.checkpoint_max_delay,
            self.wal_reload_node_bytes_max,
            self.transfer_served_cache_bytes_max,
            self.transfer_artifact_bytes_max,
        )
    }
}

impl Display for MetadataConfig {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{{ prepare_queue_depth: {}, journal_slots: {}, clients_table_max: {}, partitions_max: {}, change_log_resource_capacity: {}, change_log_activity_capacity: {} }}",
            self.prepare_queue_depth,
            self.journal_slots,
            self.clients_table_max,
            self.partitions_max,
            self.change_log_resource_capacity,
            self.change_log_activity_capacity,
        )
    }
}

impl Display for MessageBusConfig {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{{ max_batch: {}, max_message_size: {}, replica_read_buffer_size: {}, \
             peer_queue_capacity: {}, client_queue_capacity: {}, client_write_stall_timeout: {}, \
             client_request_queue_bytes_max: {}, reconnect_period: {}, close_peer_timeout: {}, \
             close_grace: {}, handshake_grace: {}, connections_max: {} }}",
            self.max_batch,
            self.max_message_size,
            self.replica_read_buffer_size,
            self.peer_queue_capacity,
            self.client_queue_capacity,
            self.client_write_stall_timeout,
            self.client_request_queue_bytes_max,
            self.reconnect_period,
            self.close_peer_timeout,
            self.close_grace,
            self.handshake_grace,
            self.connections_max.map_or_else(
                || "half of RLIMIT_NOFILE".to_owned(),
                |connections_max| connections_max.to_string()
            ),
        )
    }
}

impl Display for TcpConfig {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{{ enabled: {}, address: {}, tls: {} }}",
            self.enabled, self.address, self.tls
        )
    }
}

impl Display for TcpTlsConfig {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{{ enabled: {}, self_signed: {}, cert_file: {}, key_file: {}, client_auth: {} }}",
            self.enabled, self.self_signed, self.cert_file, self.key_file, self.client_auth
        )
    }
}

impl Display for TcpTlsClientAuthConfig {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{{ mode: {}, ca_file: {} }}", self.mode, self.ca_file)
    }
}

impl Display for QuicConfig {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{{ enabled: {}, address: {}, max_concurrent_bidi_streams: {}, initial_mtu: {}, send_window: {}, receive_window: {}, stream_receive_window: {}, keep_alive_interval: {}, max_idle_timeout: {}, certificate: {} }}",
            self.enabled,
            self.address,
            self.max_concurrent_bidi_streams,
            self.initial_mtu,
            self.send_window,
            self.receive_window,
            self.stream_receive_window,
            self.keep_alive_interval,
            self.max_idle_timeout,
            self.certificate
        )
    }
}

impl Display for QuicCertificateConfig {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{{ self_signed: {}, cert_file: {}, key_file: {} }}",
            self.self_signed, self.cert_file, self.key_file
        )
    }
}

impl Display for ExternalAuthCredentialType {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let name = match self {
            Self::UsernamePassword => "username_password",
            Self::PersonalAccessToken => "personal_access_token",
        };
        f.write_str(name)
    }
}

impl Display for ExternalAuthConfig {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{{ enabled: {}, url: [redacted], timeout: {}, max_concurrent_callouts: {}, credential_types: [",
            self.enabled, self.timeout, self.max_concurrent_callouts,
        )?;
        for (index, credential_type) in self.credential_types.iter().enumerate() {
            if index > 0 {
                f.write_str(", ")?;
            }
            write!(f, "{credential_type}")?;
        }
        f.write_str("] }")
    }
}

impl Debug for ClusterAuthConfig {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClusterAuthConfig")
            .field("enabled", &self.enabled)
            .field("shared_secret_set", &!self.shared_secret.is_empty())
            .field(
                "previous_shared_secret_set",
                &!self.previous_shared_secret.is_empty(),
            )
            .finish()
    }
}

impl Debug for ClusterJoinConfig {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClusterJoinConfig")
            .field("enabled", &self.enabled)
            .field("seeds", &self.seeds)
            .field("operation_id", &self.operation_id)
            .field("endpoint", &self.endpoint)
            .field("secret_set", &!self.secret.is_empty())
            .finish()
    }
}
