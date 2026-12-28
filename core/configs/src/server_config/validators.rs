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

//! [`Validatable`] for [`ServerConfig`].
//!
//! Delegates section by section, including
//! [`super::message_bus::MessageBusConfig::validate`], then applies the
//! cross-section invariants: JWT gating when HTTP is enabled and
//! server-default expiry sanity.

use super::COMPONENT;
use super::cluster::{STATE_CHUNK_HEADER_LEN, http_forwarding_key_material};
use super::partition::{CONCURRENT_SERVED_SEGMENTS, SEGMENT_SIZE_OVERSHOOT_BYTES};
use super::server::{QUIC_ADDRESS, ServerConfig};
use super::tcp::ClientAuthMode;
use crate::common::http::HMAC_JWT_ALGORITHMS;
use crate::common::validators::SEGMENT_MAX_SIZE_BYTES;
use crate::{ConfigEnvMappings, ConfigurationError};
use err_trail::ErrContext;
use iggy_common::{IggyExpiry, MAX_MESSAGE_SIZE_UPPER_BYTES, Validatable};
use server_common::disk_io::DiskIo;
use server_common::sharding::{
    CONSUMER_SESSION_REPORT_TIMEOUT, LIST_CLIENTS_GATHER_TIMEOUT, MIN_COMMIT_BATCH_FRAME_SIZE,
    MIN_CONSUMER_SESSION_HEARTBEAT_SIZE,
};
use std::ffi::OsStr;
use std::net::SocketAddr;
use std::path::Path;

const CONSUMER_SESSION_MISSED_REPORT_TOLERANCE: u32 = 1;

/// compio-ws (tungstenite 0.29) `write_buffer_size` default. Used to
/// evaluate the `max_write_buffer_size > write_buffer_size` invariant
/// when the operator leaves `write_buffer_size` unset; keep in sync
/// with the defaults documented in the shipped config.toml.
const WS_DEFAULT_WRITE_BUFFER_SIZE: u64 = 128 * 1024;

impl Validatable<ConfigurationError> for ServerConfig {
    fn validate(&self) -> Result<(), ConfigurationError> {
        self.validate_formation(0)
    }
}

impl ServerConfig {
    /// Validate a durable formation. Only a proven release can free a historical
    /// replica endpoint for a joiner. The formation itself is still checked in full.
    ///
    /// # Errors
    /// Returns the first invalid setting or unresolved roster conflict.
    pub fn validate_formation(&self, released_slots: u32) -> Result<(), ConfigurationError> {
        self.validate_sections(released_slots)?;
        self.validate_http()?;
        self.validate_oidc()?;
        self.validate_cluster_ports()?;

        // Validate the bus knobs BEFORE any cross-section bound derived from
        // them: `max_message_size` has a frozen ceiling in there, and an
        // operator who raised it past the ceiling must meet that error first
        // -- not the artifact-floor error below, which would send them off
        // to raise `transfer_artifact_bytes_max` and only then learn the
        // edit was impossible.
        self.message_bus
            .validate()
            .error(|e: &ConfigurationError| {
                format!("{COMPONENT} (error: {e}) - failed to validate message_bus config")
            })?;

        self.validate_transfer_bounds()?;
        self.validate_bus_frame_floors()?;
        self.validate_websocket_limits()?;
        self.quic.validate().error(|e: &ConfigurationError| {
            format!("{COMPONENT} (error: {e}) - failed to validate quic config")
        })?;
        self.ipc.validate().error(|e: &ConfigurationError| {
            format!("{COMPONENT} (error: {e}) - failed to validate ipc config")
        })?;
        self.validate_session_timeouts()
    }
}

/// `(resident_len, slots)`: the size a SEALED segment actually reaches, and how
/// many of them the served-payload budget holds at once.
///
/// Reproduces what `IggyShard::partition_transfer_admission_cap` computes at the
/// shipped defaults, which is what really decides how many rejoins one shard
/// serves concurrently. The shard divides by the CONFIGURED segment size plus
/// overshoot; this divides by the compile-time segment ceiling, and the two
/// coincide only because bootstrap pins the deployed segment size to
/// `DEFAULT_SEGMENT_SIZE`. Where they diverge this side is the conservative one,
/// so the warning it drives can over-fire but never under-fire.
///
/// The divisor is the sealed size rather than the configured target because
/// rotation checks the cap after appending. Segment size is per topic now, so
/// the sealed bound is the LARGEST segment any topic may legally declare, not a
/// configured value. The `max` floor is never zero, so the division always
/// holds, and the quotient carries the shard's own one-slot clamp so the warning
/// never claims a slot count the runtime would not admit.
fn served_transfer_slots(config: &ServerConfig) -> (u64, u64) {
    let resident_len = config
        .partition
        .transfer_artifact_bytes_max
        .as_bytes_u64()
        .max(SEGMENT_MAX_SIZE_BYTES.saturating_add(SEGMENT_SIZE_OVERSHOOT_BYTES));
    let slots = (config
        .partition
        .transfer_served_cache_bytes_max
        .as_bytes_u64()
        / resident_len)
        .max(1);
    (resident_len, slots)
}

impl ServerConfig {
    /// Validate each section on its own, in boot order.
    fn validate_sections(&self, released_slots: u32) -> Result<(), ConfigurationError> {
        self.memory_pool
            .validate()
            .error(|e: &ConfigurationError| {
                format!("{COMPONENT} (error: {e}) - failed to validate memory pool config")
            })?;
        self.data_maintenance
            .validate()
            .error(|e: &ConfigurationError| {
                format!("{COMPONENT} (error: {e}) - failed to validate data maintenance config")
            })?;
        self.personal_access_token
            .validate()
            .error(|e: &ConfigurationError| {
                format!(
                    "{COMPONENT} (error: {e}) - failed to validate personal access token config"
                )
            })?;
        self.telemetry.validate().error(|e: &ConfigurationError| {
            format!("{COMPONENT} (error: {e}) - failed to validate telemetry config")
        })?;
        self.sharding.validate().error(|e: &ConfigurationError| {
            format!("{COMPONENT} (error: {e}) - failed to validate sharding config")
        })?;
        self.cluster
            .validate_formation(released_slots)
            .error(|e: &ConfigurationError| {
                format!("{COMPONENT} (error: {e}) - failed to validate cluster config")
            })?;
        self.node.validate().error(|e: &ConfigurationError| {
            format!("{COMPONENT} (error: {e}) - failed to validate node config")
        })?;
        self.validate_tcp_bind_address()?;
        self.validate_tcp_client_auth()?;
        self.validate_client_facing_address()?;
        self.metadata.validate().error(|e: &ConfigurationError| {
            format!("{COMPONENT} (error: {e}) - failed to validate metadata config")
        })?;
        self.partition.validate().error(|e: &ConfigurationError| {
            format!("{COMPONENT} (error: {e}) - failed to validate partition config")
        })?;
        if self.partition.disk_io == DiskIo::Direct {
            self.tiered_storage.validate_direct_cache()?;
        }
        self.logging.validate().error(|e: &ConfigurationError| {
            format!("{COMPONENT} (error: {e}) - failed to validate logging config")
        })?;
        self.encryption.validate().error(|e: &ConfigurationError| {
            format!("{COMPONENT} (error: {e}) - failed to validate encryption config")
        })?;
        self.external_auth
            .validate()
            .error(|e: &ConfigurationError| {
                format!("{COMPONENT} (error: {e}) - failed to validate external auth config")
            })?;
        self.tiered_storage
            .validate()
            .error(|e: &ConfigurationError| {
                format!("{COMPONENT} (error: {e}) - failed to validate tiered storage config")
            })?;
        self.geo.validate().error(|e: &ConfigurationError| {
            format!("{COMPONENT} (error: {e}) - failed to validate geo config")
        })?;
        // The tier services of the peers run on the tiered storage tuning.
        if self.geo.has_store_peers() {
            self.tiered_storage
                .validate_tuning()
                .error(|e: &ConfigurationError| {
                    format!(
                        "{COMPONENT} (error: {e}) - failed to validate the tiered storage tuning \
                         that geo peers use"
                    )
                })?;
        }
        Ok(())
    }

    /// Checks of the `[http]` section that need its JWT and TLS settings.
    fn validate_http(&self) -> Result<(), ConfigurationError> {
        if self.http.enabled && self.http.jwt.access_token_expiry == IggyExpiry::ServerDefault {
            eprintln!("http.jwt.access_token_expiry cannot be ServerDefault when HTTP is enabled");
            return Err(ConfigurationError::InvalidConfigurationValue);
        }

        // The signing key is always HMAC (built from a shared secret; there is
        // no PEM loading path), and jsonwebtoken refuses a header algorithm
        // whose family does not match the key. An asymmetric algorithm builds
        // the manager fine and then fails every login at token generation, so
        // the server would serve HTTP that nobody can authenticate against.
        if self.http.enabled && self.http.jwt.get_algorithm().is_err() {
            let supported = HMAC_JWT_ALGORITHMS.map(|(name, _)| name).join(", ");
            eprintln!(
                "http.jwt.algorithm '{}' is not supported: the server signs with a shared \
                 secret, so only {supported} can be used. This field governs self-issued \
                 tokens only; [[http.jwt.trusted_issuers]] is unaffected, because an issuer's \
                 token is verified with the algorithm named in its own header and the matching \
                 JWKS key, never with this field",
                self.http.jwt.algorithm
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }

        if self.http.enabled
            && self.http.tls.enabled
            && (self.http.tls.cert_file.is_empty() || self.http.tls.key_file.is_empty())
        {
            eprintln!(
                "http.tls.enabled=true requires non-empty http.tls.cert_file and http.tls.key_file"
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        Ok(())
    }

    /// Checks of the `[http.oidc]` section and of what it needs from the
    /// other sections.
    fn validate_oidc(&self) -> Result<(), ConfigurationError> {
        if !self.http.enabled || !self.http.oidc.enabled {
            return Ok(());
        }
        self.http.oidc.validate()?;

        if !self.http.web_ui {
            eprintln!("http.oidc.enabled=true requires http.web_ui=true");
            return Err(ConfigurationError::InvalidConfigurationValue);
        }

        // The end of the token is the only thing that ends the access of a
        // user whom the provider disabled.
        if self.http.jwt.access_token_expiry == IggyExpiry::NeverExpire {
            eprintln!("http.oidc.enabled=true requires http.jwt.access_token_expiry to be finite");
            return Err(ConfigurationError::InvalidConfigurationValue);
        }

        // The web UI collects its token right after the sign-in, and the server
        // refuses a token that is not valid yet.
        if self.http.jwt.not_before.as_secs() > self.http.jwt.clock_skew.as_secs() {
            eprintln!(
                "http.oidc.enabled=true requires http.jwt.not_before ({}) to be at most \
                 http.jwt.clock_skew ({})",
                self.http.jwt.not_before, self.http.jwt.clock_skew
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }

        // Any node can serve any step of a sign-in, so the token that one
        // node issues must verify on every other.
        if self.cluster.enabled
            && http_forwarding_key_material(&self.http.jwt, &self.cluster).is_none()
        {
            eprintln!(
                "http.oidc.enabled=true in a cluster requires a shared JWT key: set the \
                 http.jwt secrets to the same value on every node, or enable cluster.auth"
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        Ok(())
    }

    /// Every enabled transport needs a roster port on each cluster node.
    fn validate_cluster_ports(&self) -> Result<(), ConfigurationError> {
        // Cluster mode has no port fallbacks: the roster is the single source
        // of listener ports, so every enabled transport needs an explicit
        // per-node port. Falling back to the port of a transport's top-level
        // `address` would hand two same-host nodes the same socket and fail
        // only at bind time, and a portless node would silently degrade every
        // follower-to-primary HTTP forward through it to a fail-closed 503.
        if self.cluster.enabled {
            for node in &self.cluster.nodes {
                let required_ports = [
                    ("tcp", true, node.ports.tcp),
                    ("quic", self.quic.enabled, node.ports.quic),
                    ("http", self.http.enabled, node.ports.http),
                    ("websocket", self.websocket.enabled, node.ports.websocket),
                    ("tcp_replica", true, node.ports.tcp_replica),
                ];
                for (transport, enabled, port) in required_ports {
                    if enabled && port.is_none() {
                        eprintln!(
                            "cluster node '{}' has no ports.{transport}; cluster mode requires an explicit roster port for every enabled transport",
                            node.name
                        );
                        return Err(ConfigurationError::InvalidConfigurationValue);
                    }
                }
            }
        }
        Ok(())
    }

    /// Bounds between the HTTP body cap, the state-transfer limits and the
    /// message bus frame cap.
    fn validate_transfer_bounds(&self) -> Result<(), ConfigurationError> {
        // The HTTP produce path builds its bus message in-process, so the
        // framing decoder's `max_message_size` cap never runs on it: the
        // request body is the only bound on the widest batch record that
        // path can persist. A produce request carries at most one batch and
        // base64 leaves ~25% slack, so bounding the body above the frozen
        // recovery ceiling would let a legally admitted, checksum-valid
        // batch be refused as implausible by boot-time segment recovery.
        if self.http.enabled
            && self.http.max_request_size.as_bytes_u64() > MAX_MESSAGE_SIZE_UPPER_BYTES
        {
            eprintln!(
                "{COMPONENT} http.max_request_size ({}) exceeds the frozen ceiling of \
                 {MAX_MESSAGE_SIZE_UPPER_BYTES} bytes: the HTTP produce path is not framed by \
                 the message bus, so its body size is what bounds the widest persistable batch \
                 record, and records above the ceiling are refused as implausible by boot-time \
                 segment recovery",
                self.http.max_request_size.as_bytes_u64()
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }

        // A received segment artifact can be one whole batch larger than the
        // segment cap (rotation checks the cap AFTER appending), and the real
        // batch bound is the BUS frame cap -- the server never enforces
        // `MAX_PAYLOAD_SIZE`. An artifact ceiling under that floor refuses a
        // legal segment, and the manifest check is all-or-nothing, so the
        // partition livelocks re-requesting the same segment from every peer at
        // the backoff ceiling. Caught here so it is a boot error rather than one
        // partition that silently never rejoins.
        // Segment size is per topic now, so the floor is the LARGEST segment
        // any topic may legally be created with, not a configured value.
        let artifact_floor =
            SEGMENT_MAX_SIZE_BYTES.saturating_add(self.message_bus.max_message_size.as_bytes_u64());
        if self.partition.transfer_artifact_bytes_max.as_bytes_u64() < artifact_floor {
            eprintln!(
                "{COMPONENT} partition.transfer_artifact_bytes_max ({} B) must be at least the \
                 largest legal segment ({SEGMENT_MAX_SIZE_BYTES} B) + \
                 message_bus.max_message_size ({} B) = {artifact_floor} B: a segment may close \
                 one whole batch past its cap, and an artifact ceiling below that refuses a \
                 legal segment and livelocks the partition's rejoin",
                self.partition.transfer_artifact_bytes_max.as_bytes_u64(),
                self.message_bus.max_message_size.as_bytes_u64(),
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }

        // Raising the artifact ceiling (or the segment size) without raising the
        // served-payload budget silently serialises rejoins: a whole-node rejoin
        // then walks its partitions one at a time. Warn rather than reject,
        // because running under the budget costs re-reads, not failures, and an
        // operator deliberately trading serving concurrency for memory still
        // boots.
        let (resident_len, served_slots) = served_transfer_slots(self);
        if served_slots < CONCURRENT_SERVED_SEGMENTS {
            let served_cache = self
                .partition
                .transfer_served_cache_bytes_max
                .as_bytes_u64();
            eprintln!(
                "{COMPONENT} partition.transfer_served_cache_bytes_max ({served_cache} B) holds \
                 only {served_slots} state-transfer slot(s) of {resident_len} B (the larger of \
                 partition.transfer_artifact_bytes_max and the built-in segment ceiling of \
                 {SEGMENT_MAX_SIZE_BYTES} B + {SEGMENT_SIZE_OVERSHOOT_BYTES} B of overshoot), \
                 below the {CONCURRENT_SERVED_SEGMENTS} this shard is sized to serve at once, so \
                 rejoins serialise and every cache miss re-reads and re-hashes a whole segment to \
                 serve one chunk. The segment ceiling is a compile-time constant, so the only \
                 knobs here are these two: raise transfer_served_cache_bytes_max to {} B, or \
                 lower transfer_artifact_bytes_max",
                resident_len.saturating_mul(CONCURRENT_SERVED_SEGMENTS)
            );
        }
        Ok(())
    }

    /// The bus frame cap must carry a repair round, a state-transfer chunk,
    /// a consumer-session heartbeat and a one-entry commit batch.
    fn validate_bus_frame_floors(&self) -> Result<(), ConfigurationError> {
        // Repair frames ride the bounded per-peer message-bus queue. A repair
        // round of cluster.repair_chunk_max frames that meets or overruns
        // message_bus.peer_queue_capacity drops its own tail silently, wedging
        // the repair loop into slow retries. Keep the chunk strictly below the
        // queue; this also floors peer_queue_capacity, which is otherwise only
        // checked for > 0.
        if self.cluster.repair_chunk_max >= self.message_bus.peer_queue_capacity {
            eprintln!(
                "{COMPONENT} cluster.repair_chunk_max ({}) must be < message_bus.peer_queue_capacity ({}): repair frames ride the per-peer bus queue, so a chunk that fills or overruns it drops frames and wedges repair",
                self.cluster.repair_chunk_max, self.message_bus.peer_queue_capacity
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }

        // State-transfer chunks ride the same bus. A cap that cannot carry one
        // header plus a byte of payload makes every rejoin that needs a
        // transfer impossible, and the failure surfaces only as a replica
        // connection tearing down when the frame is rejected on the read side.
        let bus_cap = self.message_bus.max_message_size.as_bytes_u64();
        if bus_cap <= STATE_CHUNK_HEADER_LEN {
            eprintln!(
                "{COMPONENT} message_bus.max_message_size ({bus_cap}) must exceed the {STATE_CHUNK_HEADER_LEN}-byte state-chunk header: state transfer serves artifact chunks over this bus, and a frame above the cap is rejected by the receiving transport, which tears down the whole replica connection"
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        if bus_cap < MIN_CONSUMER_SESSION_HEARTBEAT_SIZE as u64 {
            eprintln!(
                "{COMPONENT} message_bus.max_message_size ({bus_cap}) must hold a consumer-session heartbeat of at least {MIN_CONSUMER_SESSION_HEARTBEAT_SIZE} bytes"
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        if bus_cap < MIN_COMMIT_BATCH_FRAME_SIZE as u64 {
            eprintln!(
                "{COMPONENT} message_bus.max_message_size ({bus_cap}) must hold a Commit batch of one entry, at least {MIN_COMMIT_BATCH_FRAME_SIZE} bytes"
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        Ok(())
    }

    /// The `[websocket]` size limits, against each other and the bus frame cap.
    fn validate_websocket_limits(&self) -> Result<(), ConfigurationError> {
        // WS frame chain: websocket.max_frame_size <= websocket.max_message_size
        // <= message_bus.max_message_size. The bus's WS / WSS install path takes
        // its frame tuning from [websocket], so a WS ceiling above the bus's own
        // frame cap would admit messages the bus read-side validator then tears
        // the connection down over. An absent knob defers to the compio-ws
        // default (16 MiB frame / 64 MiB message), which satisfies the chain
        // against the shipped bus cap in practice.
        let bus_max_message_size = self.message_bus.max_message_size.as_bytes_u64();
        if let (Some(frame), Some(message)) = (
            self.websocket.max_frame_size,
            self.websocket.max_message_size,
        ) && frame.as_bytes_u64() > message.as_bytes_u64()
        {
            eprintln!(
                "{COMPONENT} websocket.max_frame_size ({}) exceeds websocket.max_message_size ({})",
                frame.as_bytes_u64(),
                message.as_bytes_u64()
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        if let Some(message) = self.websocket.max_message_size
            && message.as_bytes_u64() > bus_max_message_size
        {
            eprintln!(
                "{COMPONENT} websocket.max_message_size ({}) exceeds message_bus.max_message_size ({})",
                message.as_bytes_u64(),
                bus_max_message_size
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        if let Some(frame) = self.websocket.max_frame_size
            && frame.as_bytes_u64() > bus_max_message_size
        {
            eprintln!(
                "{COMPONENT} websocket.max_frame_size ({}) exceeds message_bus.max_message_size ({})",
                frame.as_bytes_u64(),
                bus_max_message_size
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }

        // "0", "unlimited" and "none" all parse to a zero IggyByteSize. A
        // zero WS tunable is never usable: zero message or frame ceilings
        // reject every inbound frame, and zero buffers starve the
        // compio-ws pipeline. Reject at boot instead of shipping a
        // listener that cannot serve a single message.
        for (key, size) in [
            ("read_buffer_size", self.websocket.read_buffer_size),
            ("write_buffer_size", self.websocket.write_buffer_size),
            (
                "max_write_buffer_size",
                self.websocket.max_write_buffer_size,
            ),
            ("max_message_size", self.websocket.max_message_size),
            ("max_frame_size", self.websocket.max_frame_size),
        ] {
            if let Some(size) = size
                && size.as_bytes_u64() == 0
            {
                eprintln!(
                    "{COMPONENT} websocket.{key} must be non-zero (\"0\", \"unlimited\" and \"none\" all parse to zero)"
                );
                return Err(ConfigurationError::InvalidConfigurationValue);
            }
        }

        // tungstenite asserts `max_write_buffer_size > write_buffer_size`
        // during connection setup, so a violating pair panics on every
        // accepted socket. Enforce the invariant at boot; an unset
        // write_buffer_size runs at the compio-ws default.
        if let Some(max_write) = self.websocket.max_write_buffer_size {
            let write_buffer_size = self
                .websocket
                .write_buffer_size
                .map_or(WS_DEFAULT_WRITE_BUFFER_SIZE, |size| size.as_bytes_u64());
            if max_write.as_bytes_u64() <= write_buffer_size {
                eprintln!(
                    "{COMPONENT} websocket.max_write_buffer_size ({}) must exceed websocket.write_buffer_size ({write_buffer_size})",
                    max_write.as_bytes_u64()
                );
                return Err(ConfigurationError::InvalidConfigurationValue);
            }
        }
        Ok(())
    }

    /// The session timeout against the report cadence and the cluster heartbeat.
    fn validate_session_timeouts(&self) -> Result<(), ConfigurationError> {
        // These knobs sit on shared section structs, so the rejects live
        // here rather than in those types' own `Validatable` impls. `0` /
        // `disabled` / `unlimited` all parse to the same zero duration.
        let session_timeout = self.heartbeat.session_timeout();
        let heartbeat_interval = self.consumer_group.heartbeat_interval.get_duration();
        if heartbeat_interval.is_zero() {
            eprintln!(
                "{COMPONENT} consumer_group.heartbeat_interval ({heartbeat_interval:?}) must be nonzero; the session timeout, 1.2 x heartbeat.interval, is {session_timeout:?}"
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        // Cover a missed pass, gather/send deadlines, and one interval of scheduling headroom.
        let minimum_timeout = heartbeat_interval
            .saturating_add(LIST_CLIENTS_GATHER_TIMEOUT)
            .saturating_add(CONSUMER_SESSION_REPORT_TIMEOUT)
            .saturating_mul(CONSUMER_SESSION_MISSED_REPORT_TOLERANCE + 1)
            .saturating_add(heartbeat_interval);
        if session_timeout <= minimum_timeout {
            eprintln!(
                "{COMPONENT} the session timeout, 1.2 x heartbeat.interval ({session_timeout:?}), must exceed {minimum_timeout:?}, covering three consumer_group.heartbeat_interval periods and two gather/send deadlines, allowing one missed report. Raise heartbeat.interval, which sets the session timeout also with heartbeat.enabled = false, or lower consumer_group.heartbeat_interval"
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        let cluster_timeout = self.cluster.commit_busy_heartbeat_timeout.get_duration();
        if self.cluster.enabled && session_timeout <= cluster_timeout {
            eprintln!(
                "{COMPONENT} the session timeout, 1.2 x heartbeat.interval ({session_timeout:?}), must exceed cluster.commit_busy_heartbeat_timeout ({cluster_timeout:?}). Raise heartbeat.interval"
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }

        if self
            .consumer_group
            .rebalancing_timeout
            .get_duration()
            .is_zero()
        {
            eprintln!(
                "{COMPONENT} consumer_group.rebalancing_timeout must be nonzero: it is the deadline after which a pending revocation completes without the source client committing what it was served, so zero force-transfers every partition on the next reconciler tick and reopens the duplicate-delivery window"
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        Ok(())
    }
    fn validate_tcp_bind_address(&self) -> Result<(), ConfigurationError> {
        let _: SocketAddr = parse_bind_address("tcp.address", &self.tcp.address)?;
        Ok(())
    }

    /// Client certificates are asked for during the TLS handshake, so the
    /// mode needs TLS, and a mode that checks certificates needs the CA that
    /// they chain to.
    fn validate_tcp_client_auth(&self) -> Result<(), ConfigurationError> {
        let client_auth = &self.tcp.tls.client_auth;
        if client_auth.mode == ClientAuthMode::Disabled {
            return Ok(());
        }
        for (key, enabled) in [
            ("tcp.enabled", self.tcp.enabled),
            ("tcp.tls.enabled", self.tcp.tls.enabled),
        ] {
            if !enabled {
                eprintln!(
                    "{COMPONENT} - tcp.tls.client_auth.mode = \"{}\" needs {key} = true",
                    client_auth.mode
                );
                return Err(ConfigurationError::InvalidConfigurationValue);
            }
        }
        if client_auth.ca_file.trim().is_empty() {
            eprintln!(
                "{COMPONENT} - tcp.tls.client_auth.mode = \"{}\" needs tcp.tls.client_auth.ca_file",
                client_auth.mode
            );
            return Err(ConfigurationError::InvalidConfigurationValue);
        }
        Ok(())
    }

    /// The listener the client-facing address is derived from must not bind a
    /// wildcard unless that address is declared outright. Cluster mode derives
    /// no address, each roster entry carries its own, so a wildcard passes.
    ///
    /// When running inside a container, any client listener binding loopback
    /// is unreachable from outside that network namespace, which is warned
    /// with or without a cluster.
    fn validate_client_facing_address(&self) -> Result<(), ConfigurationError> {
        let _: Vec<String> = self.validate_client_facing_address_in_env(is_container())?;
        Ok(())
    }

    fn validate_client_facing_address_in_env(
        &self,
        is_container: bool,
    ) -> Result<Vec<String>, ConfigurationError> {
        if !self.cluster.enabled
            && let Some(listener) = self.derived_address_listener()
        {
            let bind = parse_bind_address(listener.key, listener.address)?;
            if bind.ip().to_canonical().is_unspecified() && self.node.advertised_address.is_none() {
                eprintln!(
                    "{COMPONENT} - {} binds the wildcard {bind}, which says which interfaces this node \
                     accepts on rather than where a client reaches it, so cluster metadata would carry no \
                     address for this node. Set node.advertised_address to the address clients dial, or \
                     bind a concrete address.",
                    listener.key
                );
                return Err(ConfigurationError::InvalidConfigurationValue);
            }
        }

        let join_endpoint = (self.cluster.enabled && self.cluster.join.enabled)
            .then(|| self.cluster.join.endpoint_address())
            .transpose()?;
        let mut warnings = Vec::new();
        for listener in self.client_listeners() {
            if !listener.enabled {
                continue;
            }
            let bind = parse_bind_address(listener.key, listener.address)?;
            let ip = bind.ip().to_canonical();

            // A DNS endpoint binds the wildcard. Detect collisions before a seed
            // can bind the admission to this disk.
            if let Some(replica) = &join_endpoint
                && listener.key != QUIC_ADDRESS
                && bind.port() == replica.port()
                && replica
                    .socket()
                    .is_none_or(|addr| ip.is_unspecified() || addr.ip().to_canonical() == ip)
            {
                eprintln!(
                    "{COMPONENT} - cluster.join.endpoint {replica} conflicts with {} {bind}",
                    listener.key
                );
                return Err(ConfigurationError::InvalidConfigurationValue);
            }

            if ip.is_loopback() && is_container {
                let env_var =
                    Self::find_by_config_path(listener.key).map_or(listener.key, |m| m.env_name);
                let port = bind.port();
                // The roster replaces the port in cluster mode, so only the ip
                // of this address is what the listener binds there.
                let bound = if self.cluster.enabled {
                    bind.ip().to_string()
                } else {
                    bind.to_string()
                };
                let hint = if self.cluster.enabled {
                    format!(
                        " Set {env_var}=0.0.0.0:{port}, or bind the ip of this node's \
                         cluster.nodes entry. The port comes from that entry."
                    )
                } else if self.node.advertised_address.is_none() {
                    format!(
                        " Set {env_var}=0.0.0.0:{port} together with IGGY_NODE_ADVERTISED_ADDRESS, or bind a concrete address."
                    )
                } else {
                    format!(" Set {env_var} or bind a concrete address.")
                };
                let msg = format!(
                    "{COMPONENT} - {} binds the loopback address {bound} inside a container; the \
                     server will not be reachable from outside this network namespace.{hint}",
                    listener.key
                );
                eprintln!("{msg}");
                warnings.push(msg);
            }
        }

        Ok(warnings)
    }
}

#[cfg(target_os = "linux")]
const CONTAINER_CGROUP_MARKERS: &[&str] = &[
    "/docker/",
    "/docker-",
    "/libpod-",
    "/podman/",
    "/kubepods/",
    "/kubepods-",
    "/containerd/",
    "/lxc/",
];

/// Returns true when the process is executing inside a container.
fn is_container() -> bool {
    is_container_indicators(
        Path::new("/.dockerenv"),
        Path::new("/run/.containerenv"),
        std::env::var_os("container").as_deref(),
        std::env::var_os("KUBERNETES_SERVICE_HOST").as_deref(),
        "/proc/self/cgroup",
    )
}

fn is_container_indicators(
    dockerenv_path: &Path,
    containerenv_path: &Path,
    container_env: Option<&OsStr>,
    k8s_env: Option<&OsStr>,
    cgroup_path: &str,
) -> bool {
    if dockerenv_path.exists() || containerenv_path.exists() {
        return true;
    }

    if container_env.is_some() || k8s_env.is_some() {
        return true;
    }

    #[cfg(target_os = "linux")]
    {
        if let Ok(cgroup) = std::fs::read_to_string(cgroup_path)
            && cgroup.lines().any(|line| {
                CONTAINER_CGROUP_MARKERS
                    .iter()
                    .any(|marker| line.contains(marker))
            })
        {
            return true;
        }
    }

    #[cfg(not(target_os = "linux"))]
    let _: &str = cgroup_path;

    false
}

/// A listener's bind address, which is a literal IP and a port and nothing
/// else. `context` names the config key so the operator reads back the one
/// they wrote.
fn parse_bind_address(context: &str, address: &str) -> Result<SocketAddr, ConfigurationError> {
    address.parse::<SocketAddr>().map_err(|error| {
        eprintln!(
            "{COMPONENT} - {context} '{address}' is not an address and port: {error}. The host \
             is required and must be a literal IP, so ':PORT' and 'hostname:PORT' are both \
             rejected; use 127.0.0.1:PORT for loopback or 0.0.0.0:PORT to accept on every \
             interface."
        );
        ConfigurationError::InvalidConfigurationValue
    })
}

#[cfg(test)]
#[expect(
    clippy::let_underscore_must_use,
    clippy::let_underscore_untyped,
    reason = "test code stops at the first broken assumption"
)]
mod tests {
    use super::super::cluster::{ClusterNodeConfig, TransportPorts};
    use super::*;
    use figment::Figment;
    use figment::providers::{Format, Toml};

    const DEFAULT_CONFIG: &str = include_str!("../../../server/config.toml");

    /// Deep-merge a partial override over the shipped default, mirroring the
    /// file-over-embedded layering the runtime loader performs.
    fn config_with_override(override_toml: &str) -> ServerConfig {
        Figment::new()
            .merge(Toml::string(DEFAULT_CONFIG))
            .merge(Toml::string(override_toml))
            .extract()
            .expect("config deserializes")
    }

    /// The per-topic `segment_size` ceiling lives in `iggy_common`, which cannot
    /// import this crate. Admission reads it from there; boot validation reads
    /// the constant here. This is the only place both are visible.
    #[test]
    fn given_segment_maximum_when_compared_to_the_option_ceiling_should_match() {
        assert_eq!(
            SEGMENT_MAX_SIZE_BYTES,
            iggy_common::MAX_TOPIC_SEGMENT_SIZE,
            "the option ceiling and the segment maximum must move together"
        );
    }

    /// Admission may cap a topic's `segment_size` at
    /// [`iggy_common::MAX_TOPIC_SEGMENT_SIZE`] flat only while boot refuses any
    /// config whose artifact budget cannot carry a segment that large plus one
    /// bus frame. Without that refusal the ceiling would have to be per node.
    #[test]
    fn given_artifact_budget_below_the_segment_ceiling_when_validating_should_reject() {
        let config = config_with_override(
            "[partition]\ntransfer_artifact_bytes_max = \"1 GiB\"\n[message_bus]\nmax_message_size = \"1 MiB\"\n",
        );
        assert!(
            config.validate().is_err(),
            "an artifact budget under segment maximum + one frame must refuse boot"
        );
    }

    #[test]
    fn given_an_invalid_ipc_section_when_validating_should_reject() {
        for key in ["chunk_size = \"0\"", "chunk_size = \"4 GiB\""] {
            let config = config_with_override(&format!("[ipc]\n{key}\n"));
            assert!(config.validate().is_err(), "[ipc] {key} must refuse boot");
        }
    }

    #[test]
    fn given_the_shipped_config_when_reading_client_auth_should_default_to_disabled() {
        let config = config_with_override("");

        assert_eq!(config.tcp.tls.client_auth.mode, ClientAuthMode::Disabled);
        assert_eq!(config.tcp.tls.client_auth.ca_file, "");
        config.validate().expect("the shipped defaults must boot");
    }

    #[test]
    fn given_client_auth_without_tls_when_validating_should_reject() {
        for mode in ["optional", "required"] {
            let config = config_with_override(&format!(
                "[tcp.tls]\nenabled = false\n[tcp.tls.client_auth]\nmode = \"{mode}\"\nca_file = \"ca.pem\"\n"
            ));
            assert!(
                config.validate().is_err(),
                "mode {mode} without tcp.tls.enabled must refuse boot"
            );
        }
    }

    #[test]
    fn given_client_auth_with_the_tcp_listener_disabled_when_validating_should_reject() {
        for mode in ["optional", "required"] {
            let config = config_with_override(&format!(
                "[tcp]\nenabled = false\n[tcp.tls]\nenabled = true\n[tcp.tls.client_auth]\nmode = \"{mode}\"\nca_file = \"ca.pem\"\n"
            ));
            assert!(
                config.validate().is_err(),
                "mode {mode} without tcp.enabled must refuse boot"
            );
        }
    }

    #[test]
    fn given_client_auth_without_a_ca_file_when_validating_should_reject() {
        for ca_file in ["", "  "] {
            let config = config_with_override(&format!(
                "[tcp.tls]\nenabled = true\n[tcp.tls.client_auth]\nmode = \"required\"\nca_file = \"{ca_file}\"\n"
            ));
            assert!(
                config.validate().is_err(),
                "a blank ca_file must refuse boot while client certificates are checked"
            );
        }
    }

    #[test]
    fn given_client_auth_with_tls_and_a_ca_file_when_validating_should_accept() {
        for mode in ["optional", "required"] {
            let config = config_with_override(&format!(
                "[tcp.tls]\nenabled = true\n[tcp.tls.client_auth]\nmode = \"{mode}\"\nca_file = \"ca.pem\"\n"
            ));
            config
                .validate()
                .expect("a checked mode with TLS and a CA must boot");
        }
    }

    #[test]
    fn given_an_unknown_client_auth_mode_when_deserializing_should_fail() {
        let parsed = Figment::new()
            .merge(Toml::string(DEFAULT_CONFIG))
            .merge(Toml::string(
                "[tcp.tls.client_auth]\nmode = \"mandatory\"\n",
            ))
            .extract::<ServerConfig>();

        assert!(parsed.is_err(), "a mode outside the three names is a typo");
    }

    /// The link is on by default, and the boot keeps it off without the TCP
    /// listener and on a system that is not Linux. So neither case may refuse
    /// boot.
    #[test]
    fn given_the_link_on_without_the_tcp_listener_when_validating_should_accept() {
        let config = config_with_override("[tcp]\nenabled = false\n[ipc]\nenabled = true\n");

        config
            .validate()
            .expect("the boot keeps the link off without the TCP listener");
    }

    #[test]
    fn given_wildcard_bind_without_advertised_address_when_validating_should_reject() {
        for wildcard in ["0.0.0.0:8090", "[::]:8090", "[::ffff:0.0.0.0]:8090"] {
            let config = config_with_override(&format!(
                "[tcp]\naddress = \"{wildcard}\"\n[cluster]\nenabled = false\n"
            ));
            assert!(
                config.validate().is_err(),
                "{wildcard} names no address a client can dial"
            );
        }
    }

    #[test]
    fn given_a_hostless_or_named_bind_address_when_validating_should_reject() {
        for address in [":8090", "localhost:8090", "0.0.0.0", "not-an-address"] {
            let config = config_with_override(&format!("[tcp]\naddress = \"{address}\"\n"));
            assert!(
                config.validate().is_err(),
                "{address} does not name a bind address"
            );
        }
    }

    #[test]
    fn given_wildcard_bind_with_advertised_address_when_validating_should_pass() {
        let config = config_with_override(
            "[tcp]\naddress = \"0.0.0.0:8090\"\n[cluster]\nenabled = false\n\
             [node]\nadvertised_address = \"broker-1.example.com\"\n",
        );
        assert!(config.validate().is_ok());
    }

    #[test]
    fn given_concrete_bind_without_advertised_address_when_validating_should_pass() {
        let config = config_with_override(
            "[tcp]\naddress = \"192.0.2.10:8090\"\n[cluster]\nenabled = false\n",
        );
        assert!(config.validate().is_ok());
    }

    #[test]
    fn given_loopback_bind_in_container_when_validating_should_warn_and_pass() {
        let config = config_with_override(
            "[tcp]\naddress = \"127.0.0.1:8090\"\n[cluster]\nenabled = false\n",
        );
        let warnings = config
            .validate_client_facing_address_in_env(true)
            .expect("validation should pass");
        assert_eq!(warnings.len(), 4);
        for warning in &warnings {
            assert!(warning.contains("outside this network namespace"));
            assert!(warning.contains("together with IGGY_NODE_ADVERTISED_ADDRESS"));
        }
        assert!(warnings[0].contains("IGGY_TCP_ADDRESS=0.0.0.0:8090"));
        assert!(warnings[1].contains("IGGY_WEBSOCKET_ADDRESS=0.0.0.0:8092"));
        assert!(warnings[2].contains("IGGY_QUIC_ADDRESS=0.0.0.0:8080"));
        assert!(warnings[3].contains("IGGY_HTTP_ADDRESS=0.0.0.0:3000"));
    }

    #[test]
    fn given_loopback_bind_outside_container_when_validating_should_pass_without_warning() {
        for cluster_enabled in [false, true] {
            let config = config_with_override(&format!(
                "[tcp]\naddress = \"127.0.0.1:8090\"\n[cluster]\nenabled = {cluster_enabled}\n"
            ));
            let warnings = config
                .validate_client_facing_address_in_env(false)
                .expect("validation should pass");
            assert!(
                warnings.is_empty(),
                "loopback outside container must not produce a warning, cluster.enabled = {cluster_enabled}"
            );
        }
    }

    #[test]
    fn given_loopback_bind_in_container_with_cluster_enabled_when_validating_should_warn_and_pass()
    {
        // Cluster mode ignores node.advertised_address, so the hint must not
        // name it whether it is set or not.
        for node_section in [
            "",
            "[node]\nadvertised_address = \"broker-1.example.com\"\n",
        ] {
            let config = config_with_override(&format!(
                "[tcp]\naddress = \"127.0.0.1:8090\"\n[cluster]\nenabled = true\n{node_section}"
            ));
            let warnings = config
                .validate_client_facing_address_in_env(true)
                .expect("validation should pass");
            assert_eq!(warnings.len(), 4);
            for warning in &warnings {
                assert!(warning.contains("outside this network namespace"));
                assert!(warning.contains("the ip of this node's cluster.nodes entry"));
                // The roster port replaces the configured one, so the line
                // must not name a port as bound.
                assert!(warning.contains("the loopback address 127.0.0.1 inside a container"));
                assert!(!warning.contains("IGGY_NODE_ADVERTISED_ADDRESS"));
            }
            assert!(warnings[0].contains("Set IGGY_TCP_ADDRESS=0.0.0.0:8090, or bind"));
            assert!(warnings[1].contains("Set IGGY_WEBSOCKET_ADDRESS=0.0.0.0:8092, or bind"));
            assert!(warnings[2].contains("Set IGGY_QUIC_ADDRESS=0.0.0.0:8080, or bind"));
            assert!(warnings[3].contains("Set IGGY_HTTP_ADDRESS=0.0.0.0:3000, or bind"));
        }
    }

    #[test]
    fn given_named_bind_address_on_a_clustered_listener_when_validating_should_reject() {
        let config = config_with_override(
            "[http]\naddress = \"localhost:3000\"\n[cluster]\nenabled = true\n",
        );
        assert!(
            config.validate_client_facing_address_in_env(false).is_err(),
            "a hostname is no bind address, with or without a cluster"
        );
    }

    #[test]
    fn given_loopback_bind_in_container_with_advertised_address_when_validating_should_warn_and_pass()
     {
        let config = config_with_override(
            "[tcp]\naddress = \"0.0.0.0:8090\"\n[cluster]\nenabled = false\n\
             [node]\nadvertised_address = \"broker-1.example.com\"\n",
        );
        let warnings = config
            .validate_client_facing_address_in_env(true)
            .expect("validation should pass");
        assert_eq!(warnings.len(), 3);
        for warning in &warnings {
            assert!(warning.contains("outside this network namespace"));
            assert!(!warning.contains("0.0.0.0"));
            assert!(!warning.contains("together with IGGY_NODE_ADVERTISED_ADDRESS"));
        }
        assert!(warnings[0].contains("Set IGGY_WEBSOCKET_ADDRESS or bind a concrete address."));
        assert!(warnings[1].contains("Set IGGY_QUIC_ADDRESS or bind a concrete address."));
        assert!(warnings[2].contains("Set IGGY_HTTP_ADDRESS or bind a concrete address."));
    }

    #[test]
    fn given_dockerenv_file_when_checking_container_should_return_true() {
        let temp_dir = std::env::temp_dir();
        let marker = temp_dir.join(format!("test_dockerenv_{}", std::process::id()));
        std::fs::write(&marker, "").unwrap();
        let non_existent = temp_dir.join("non_existent_indicator");
        let result =
            is_container_indicators(&marker, &non_existent, None, None, "/non/existent/cgroup");
        let _ = std::fs::remove_file(&marker);
        assert!(result);
    }

    #[test]
    fn given_containerenv_file_when_checking_container_should_return_true() {
        let temp_dir = std::env::temp_dir();
        let marker = temp_dir.join(format!("test_containerenv_{}", std::process::id()));
        std::fs::write(&marker, "").unwrap();
        let non_existent = temp_dir.join("non_existent_indicator");
        let result =
            is_container_indicators(&non_existent, &marker, None, None, "/non/existent/cgroup");
        let _ = std::fs::remove_file(&marker);
        assert!(result);
    }

    #[test]
    fn given_container_env_var_when_checking_container_should_return_true() {
        let non_existent = Path::new("/non/existent/path/to/indicator");
        assert!(is_container_indicators(
            non_existent,
            non_existent,
            Some(OsStr::new("docker")),
            None,
            "/non/existent/cgroup"
        ));
    }

    #[test]
    fn given_kubernetes_env_var_when_checking_container_should_return_true() {
        let non_existent = Path::new("/non/existent/path/to/indicator");
        assert!(is_container_indicators(
            non_existent,
            non_existent,
            None,
            Some(OsStr::new("10.0.0.1")),
            "/non/existent/cgroup"
        ));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn given_cgroup_with_docker_marker_when_checking_container_should_return_true() {
        let temp_dir = std::env::temp_dir();
        let cgroup_file = temp_dir.join(format!("test_docker_cgroup_{}", std::process::id()));
        std::fs::write(
            &cgroup_file,
            "0::/system.slice/docker-e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855.scope\n",
        )
        .unwrap();
        let non_existent = temp_dir.join("non_existent_indicator");
        let result = is_container_indicators(
            &non_existent,
            &non_existent,
            None,
            None,
            cgroup_file.to_str().unwrap(),
        );
        let _ = std::fs::remove_file(&cgroup_file);
        assert!(result);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn given_host_cgroup_without_markers_when_checking_container_should_return_false() {
        let temp_dir = std::env::temp_dir();
        let cgroup_file = temp_dir.join(format!("test_host_cgroup_{}", std::process::id()));
        std::fs::write(
            &cgroup_file,
            "0::/user.slice/user-1000.slice/session-1.scope\n",
        )
        .unwrap();
        let non_existent = temp_dir.join("non_existent_indicator");
        let result = is_container_indicators(
            &non_existent,
            &non_existent,
            None,
            None,
            cgroup_file.to_str().unwrap(),
        );
        let _ = std::fs::remove_file(&cgroup_file);
        assert!(!result);
    }

    #[test]
    fn given_missing_container_indicators_when_checking_container_should_return_false() {
        let non_existent = Path::new("/non/existent/path/to/indicator");
        assert!(!is_container_indicators(
            non_existent,
            non_existent,
            None,
            None,
            "/non/existent/cgroup"
        ));
    }

    #[test]
    fn given_wildcard_bind_on_a_disabled_listener_when_validating_should_pass() {
        let config = config_with_override(
            "[tcp]\nenabled = false\naddress = \"0.0.0.0:8090\"\n[cluster]\nenabled = false\n",
        );
        assert!(config.validate().is_ok());
    }

    #[test]
    fn given_wildcard_bind_on_the_first_enabled_listener_when_validating_should_reject() {
        let config = config_with_override(
            "[tcp]\nenabled = false\n[websocket]\nenabled = false\n[quic]\nenabled = false\n\
             [http]\naddress = \"0.0.0.0:3000\"\n[cluster]\nenabled = false\n",
        );
        assert!(
            config.validate().is_err(),
            "an http-only server derives its address from http.address"
        );
    }

    #[test]
    fn given_every_client_listener_disabled_when_validating_should_pass() {
        let config = config_with_override(
            "[tcp]\nenabled = false\naddress = \"0.0.0.0:8090\"\n[websocket]\nenabled = false\n\
             [quic]\nenabled = false\n[http]\nenabled = false\n[cluster]\nenabled = false\n",
        );
        assert!(config.validate().is_ok());
    }

    #[test]
    fn given_clustered_wildcard_bind_without_advertised_address_when_validating_should_pass() {
        // The roster answers the client-facing address per node, so the bind
        // address is free to be a wildcard with nothing declared here.
        let config =
            config_with_override("[tcp]\naddress = \"0.0.0.0:8090\"\n[cluster]\nenabled = true\n");
        assert!(config.validate().is_ok());
    }

    #[test]
    fn given_shipped_default_config_when_validating_should_pass() {
        let config: ServerConfig = Figment::new()
            .merge(Toml::string(DEFAULT_CONFIG))
            .extract()
            .expect("default config deserializes");
        config.validate().expect("pristine config must validate");
    }

    #[test]
    fn given_web_ui_enabled_when_validating_should_pass() {
        let config = config_with_override("[http]\nweb_ui = true\n");
        config
            .validate()
            .expect("web_ui is served by the server and must validate");
    }

    #[test]
    fn given_asymmetric_jwt_algorithm_when_validating_should_reject() {
        // Boots clean today and then fails every login: the key is HMAC and
        // jsonwebtoken refuses a mismatched algorithm family at sign time.
        for algorithm in ["RS256", "RS384", "RS512", "ES256", "not-an-algorithm"] {
            let config =
                config_with_override(&format!("[http.jwt]\nalgorithm = \"{algorithm}\"\n"));
            assert!(
                config.validate().is_err(),
                "{algorithm} has no key material and must not boot"
            );
        }
    }

    #[test]
    fn given_hmac_jwt_algorithm_when_validating_should_pass() {
        for (algorithm, _) in HMAC_JWT_ALGORITHMS {
            let config =
                config_with_override(&format!("[http.jwt]\nalgorithm = \"{algorithm}\"\n"));
            config
                .validate()
                .unwrap_or_else(|_| panic!("{algorithm} is signable and must validate"));
        }
    }

    #[test]
    fn given_asymmetric_jwt_algorithm_when_http_disabled_should_pass() {
        // No listener means no token is ever issued, so a stale algorithm is
        // inert rather than a broken deployment.
        let config =
            config_with_override("[http]\nenabled = false\n\n[http.jwt]\nalgorithm = \"RS256\"\n");
        config
            .validate()
            .expect("a disabled HTTP listener never signs a token");
    }

    // The shipped budget is exactly two artifact ceilings, so the pristine
    // config sits on the boundary and a single MiB past it starves a slot.
    #[test]
    fn given_artifact_ceiling_starving_transfer_slots_when_validating_should_warn_only() {
        let config =
            config_with_override("[partition]\ntransfer_artifact_bytes_max = \"1089 MiB\"\n");
        assert_eq!(served_transfer_slots(&config).1, 1);
        config
            .validate()
            .expect("a starved served cache warns but still boots");
    }

    #[test]
    fn given_artifact_ceiling_at_transfer_slot_boundary_when_sizing_should_keep_full_slot_count() {
        let config = config_with_override("");
        assert_eq!(
            served_transfer_slots(&config).1,
            CONCURRENT_SERVED_SEGMENTS,
            "the shipped defaults must serve the concurrency they are sized for"
        );
    }

    #[test]
    fn given_served_cache_raised_with_artifact_ceiling_when_validating_should_keep_transfer_slots()
    {
        let config = config_with_override(
            "[partition]\ntransfer_artifact_bytes_max = \"2 GiB\"\ntransfer_served_cache_bytes_max = \"4 GiB\"\n",
        );
        assert_eq!(served_transfer_slots(&config).1, CONCURRENT_SERVED_SEGMENTS);
        config.validate().expect("budget raised in step must boot");
    }

    #[test]
    fn given_peer_queue_capacity_not_above_repair_chunk_max_when_validating_should_reject() {
        // The default repair_chunk_max (128) must stay strictly below
        // peer_queue_capacity; shrinking the queue to the chunk size is the
        // silent wedged-repair footgun this cross-section guard closes.
        let config = config_with_override("[message_bus]\npeer_queue_capacity = 128\n");
        assert!(config.validate().is_err());
    }

    #[test]
    fn given_repair_chunk_max_at_peer_queue_capacity_when_validating_should_reject() {
        let config = config_with_override(
            "[cluster]\nrepair_chunk_max = 256\n\n[message_bus]\npeer_queue_capacity = 256\n",
        );
        assert!(config.validate().is_err());
    }

    #[test]
    fn given_repair_chunk_max_below_peer_queue_capacity_when_validating_should_pass() {
        let config = config_with_override(
            "[cluster]\nrepair_chunk_max = 255\n\n[message_bus]\npeer_queue_capacity = 256\n",
        );
        config
            .validate()
            .expect("a chunk below the peer queue capacity must validate");
    }

    #[test]
    fn given_ws_frame_size_above_ws_message_size_when_validating_should_reject() {
        let config = config_with_override(
            "[websocket]\nmax_message_size = \"1 MiB\"\nmax_frame_size = \"2 MiB\"\n",
        );
        assert!(config.validate().is_err());
    }

    // The shipped bus cap is 64 MiB, so a 128 MiB WS ceiling breaks the chain.
    #[test]
    fn given_ws_message_size_above_bus_max_message_size_when_validating_should_reject() {
        let config = config_with_override("[websocket]\nmax_message_size = \"128 MiB\"\n");
        assert!(config.validate().is_err());
    }

    #[test]
    fn given_ws_frame_size_above_bus_max_message_size_when_validating_should_reject() {
        let config = config_with_override("[websocket]\nmax_frame_size = \"128 MiB\"\n");
        assert!(config.validate().is_err());
    }

    // The HTTP produce path is not bus-framed, so its body cap is the only
    // bound on the widest record that path can persist.
    #[test]
    fn given_http_max_request_size_above_recovery_ceiling_when_validating_should_reject() {
        let config = config_with_override("[http]\nmax_request_size = \"257 MiB\"\n");
        assert!(config.validate().is_err());
    }

    #[test]
    fn given_http_max_request_size_at_recovery_ceiling_when_validating_should_pass() {
        let config = config_with_override("[http]\nmax_request_size = \"256 MiB\"\n");
        assert!(config.validate().is_ok());
    }

    #[test]
    fn given_http_disabled_when_max_request_size_above_ceiling_should_pass() {
        let config =
            config_with_override("[http]\nenabled = false\nmax_request_size = \"257 MiB\"\n");
        assert!(config.validate().is_ok());
    }

    #[test]
    fn given_ws_frame_chain_in_ascending_order_when_validating_should_pass() {
        let config = config_with_override(
            "[websocket]\nmax_message_size = \"32 MiB\"\nmax_frame_size = \"16 MiB\"\n",
        );
        config
            .validate()
            .expect("frame <= message <= bus cap must validate");
    }

    // "unlimited" is not a supported sentinel for the WS size knobs: it
    // parses to zero, which as a cap would reject every message.
    #[test]
    fn given_zero_ws_size_when_validating_should_reject() {
        let config = config_with_override("[websocket]\nmax_message_size = \"unlimited\"\n");
        assert!(config.validate().is_err());
    }

    // tungstenite panics on this pair at connection setup; boot must
    // reject it first.
    #[test]
    fn given_max_write_buffer_at_write_buffer_when_validating_should_reject() {
        let config = config_with_override(
            "[websocket]\nwrite_buffer_size = \"256 KiB\"\nmax_write_buffer_size = \"256 KiB\"\n",
        );
        assert!(config.validate().is_err());
    }

    #[test]
    fn given_max_write_buffer_below_default_write_buffer_when_validating_should_reject() {
        let config = config_with_override("[websocket]\nmax_write_buffer_size = \"64 KiB\"\n");
        assert!(config.validate().is_err());
    }

    #[test]
    fn given_max_write_buffer_above_write_buffer_when_validating_should_pass() {
        let config = config_with_override(
            "[websocket]\nwrite_buffer_size = \"128 KiB\"\nmax_write_buffer_size = \"1 MiB\"\n",
        );
        config
            .validate()
            .expect("max write buffer above write buffer must validate");
    }

    // The size knobs are strictly typed; a malformed string must fail
    // deserialization at load rather than degrade to the compio-ws default.
    #[test]
    fn given_malformed_ws_size_string_when_deserializing_should_reject() {
        let result: Result<ServerConfig, _> = Figment::new()
            .merge(Toml::string(DEFAULT_CONFIG))
            .merge(Toml::string(
                "[websocket]\nmax_message_size = \"not-a-size\"\n",
            ))
            .extract();
        assert!(
            result.is_err(),
            "malformed websocket.max_message_size must fail config load"
        );
    }

    // The shipped config is single-node (cluster.enabled = false), where the
    // cross-section rule above is the only repair_chunk_max check that used to
    // run; its structural bounds have to hold there too.
    #[test]
    fn given_single_node_zero_repair_chunk_max_when_validating_should_reject() {
        let config = config_with_override("[cluster]\nrepair_chunk_max = 0\n");
        assert!(config.validate().is_err());
    }

    #[test]
    fn given_single_node_repair_chunk_max_above_ceiling_when_validating_should_reject() {
        // Queue widened past the chunk so the cross-section rule passes and
        // only the structural ceiling can reject.
        let config = config_with_override(
            "[cluster]\nrepair_chunk_max = 2000\n\n[message_bus]\npeer_queue_capacity = 4096\n",
        );
        assert!(config.validate().is_err());
    }

    #[test]
    fn given_invalid_session_liveness_intervals_when_validating_should_reject() {
        for (report_interval, heartbeat_interval) in [
            ("0", "30s"),
            ("5s", "0"),
            ("5s", "disabled"),
            ("5s", "unlimited"),
            ("500ms", "2s"),
            ("500ms", "5s"),
            ("500ms", "6250ms"),
            ("500ms", "6416ms"),
            ("20s", "22500ms"),
            ("20s", "55s"),
            ("30s", "25s"),
            ("31s", "25s"),
        ] {
            let config = config_with_override(&format!(
                "[consumer_group]\nheartbeat_interval = \"{report_interval}\"\n[heartbeat]\ninterval = \"{heartbeat_interval}\"\n"
            ));
            assert!(
                config.validate().is_err(),
                "accepted {report_interval} reports with a {heartbeat_interval} heartbeat"
            );
        }
    }

    #[test]
    fn given_session_timeout_above_missed_report_budget_when_validating_should_pass() {
        let config = config_with_override(
            "[consumer_group]\nheartbeat_interval = \"500ms\"\n[heartbeat]\ninterval = \"6417ms\"\n",
        );
        assert!(config.validate().is_ok());
    }

    #[test]
    fn given_replica_frame_limits_when_validating_should_require_one_session_and_one_commit() {
        for (cap, valid) in [
            (MIN_CONSUMER_SESSION_HEARTBEAT_SIZE - 1, false),
            (MIN_COMMIT_BATCH_FRAME_SIZE - 1, false),
            (MIN_COMMIT_BATCH_FRAME_SIZE, true),
        ] {
            let config =
                config_with_override(&format!("[message_bus]\nmax_message_size = \"{cap} B\"\n"));
            assert_eq!(config.validate().is_ok(), valid, "frame cap {cap}");
        }
    }

    #[test]
    fn given_session_timeout_within_cluster_liveness_window_when_validating_should_reject() {
        for interval in ["12500ms", "15s"] {
            let config = config_with_override(&format!(
                "[cluster]\nenabled = true\ncommit_busy_heartbeat_timeout = \"18s\"\n[consumer_group]\nheartbeat_interval = \"500ms\"\n[heartbeat]\ninterval = \"{interval}\"\n"
            ));
            assert!(config.validate().is_err(), "accepted {interval}");
        }
        let config = config_with_override(
            "[cluster]\nenabled = true\ncommit_busy_heartbeat_timeout = \"18s\"\n[consumer_group]\nheartbeat_interval = \"500ms\"\n[heartbeat]\ninterval = \"16s\"\n",
        );
        assert!(config.validate().is_ok());
    }

    #[test]
    fn given_zero_rebalancing_timeout_when_validating_should_reject() {
        let config = config_with_override("[consumer_group]\nrebalancing_timeout = \"0\"\n");
        assert!(config.validate().is_err());
    }

    #[test]
    fn given_disabled_rebalancing_timeout_when_validating_should_reject() {
        // "disabled" reads like an opt-out but parses to the same zero
        // duration, which force-transfers every revocation instead.
        let config = config_with_override("[consumer_group]\nrebalancing_timeout = \"disabled\"\n");
        assert!(config.validate().is_err());
    }

    #[test]
    fn given_zero_heartbeat_interval_when_validating_should_reject() {
        // The session timeout derives from the interval even with heartbeat
        // checks off, so zero would expire every session on its first pass.
        for enabled in [true, false] {
            let config = config_with_override(&format!(
                "[heartbeat]\nenabled = {enabled}\ninterval = \"0\"\n"
            ));
            assert!(config.validate().is_err(), "accepted enabled = {enabled}");
        }
    }

    // http.enabled needs a non-ServerDefault JWT expiry to clear the sibling
    // check above; ServerConfig::default() already satisfies that.
    fn https_config(cert_file: &str, key_file: &str) -> ServerConfig {
        let mut cfg = ServerConfig::default();
        cfg.http.enabled = true;
        cfg.http.tls.enabled = true;
        cfg.http.tls.cert_file = cert_file.to_string();
        cfg.http.tls.key_file = key_file.to_string();
        cfg
    }

    #[test]
    fn validate_rejects_tls_enabled_with_empty_cert_file() {
        let cfg = https_config("", "key.pem");
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn validate_accepts_tls_enabled_with_both_files_set() {
        let cfg = https_config("cert.pem", "key.pem");
        assert!(cfg.validate().is_ok());
    }

    fn cluster_node(replica_id: u8, http: Option<u16>) -> ClusterNodeConfig {
        ClusterNodeConfig {
            rack: None,
            name: format!("node-{replica_id}"),
            ip: Some("127.0.0.1".to_string()),
            hostname: None,
            advertised_address: None,
            advertised_addresses: Vec::new(),
            replica_id,
            ports: TransportPorts {
                tcp: Some(8090 + u16::from(replica_id)),
                quic: Some(8080 + u16::from(replica_id)),
                http,
                websocket: Some(8070 + u16::from(replica_id)),
                tcp_replica: Some(9090 + u16::from(replica_id)),
            },
        }
    }

    fn clustered_http_config(nodes: Vec<ClusterNodeConfig>) -> ServerConfig {
        let mut cfg = ServerConfig::default();
        cfg.http.enabled = true;
        cfg.cluster.enabled = true;
        cfg.cluster.name = "test-cluster".to_string();
        cfg.cluster.nodes = nodes;
        cfg
    }

    #[test]
    fn validate_join_rejects_replica_conflicts_with_enabled_tcp_listeners() {
        let mut cfg = clustered_http_config(Vec::new());
        cfg.cluster.auth.enabled = true;
        cfg.cluster.auth.shared_secret = "0123456789abcdef0123456789abcdef".to_string();
        cfg.cluster.join.enabled = true;
        cfg.cluster.join.operation_id = 1;
        cfg.cluster.join.seeds = vec!["seed.example:9090".to_string()];
        cfg.tcp.enabled = true;
        cfg.tcp.address = "0.0.0.0:8090".to_string();
        cfg.http.address = "127.0.0.1:3000".to_string();
        cfg.websocket.enabled = true;
        cfg.websocket.address = "0.0.0.0:8092".to_string();
        cfg.quic.enabled = true;
        cfg.quic.address = "0.0.0.0:8080".to_string();

        for endpoint in ["joiner.example:8080", "127.0.0.2:3000"] {
            cfg.cluster.join.endpoint = endpoint.to_string();
            assert!(cfg.validate().is_ok(), "{endpoint} should be available");
        }
        for endpoint in [
            "joiner.example:8090",
            "joiner.example:8092",
            "127.0.0.1:8090",
            "127.0.0.1:3000",
            "joiner.example:3000",
        ] {
            cfg.cluster.join.endpoint = endpoint.to_string();
            assert!(cfg.validate().is_err(), "{endpoint} should conflict");
        }
        cfg.http.enabled = false;
        assert!(cfg.validate().is_ok());
    }

    // Keyless cluster+http boots: forwarding degrades to off instead of
    // failing the whole server.
    #[test]
    fn validate_accepts_cluster_http_without_jwt_secret_or_cluster_auth() {
        let cfg = clustered_http_config(vec![
            cluster_node(0, Some(3000)),
            cluster_node(1, Some(3001)),
        ]);
        assert!(cfg.validate().is_ok());
    }

    // Cluster mode has no port fallbacks, so a portless roster node is
    // invalid even when forwarding is off (keyless).
    #[test]
    fn validate_rejects_keyless_cluster_http_with_portless_roster_node() {
        let cfg = clustered_http_config(vec![cluster_node(0, Some(3000)), cluster_node(1, None)]);
        assert!(cfg.validate().is_err());
    }

    // The explicit-port rule covers every enabled transport, not just http.
    #[test]
    fn validate_rejects_cluster_node_without_port_for_enabled_quic() {
        let mut cfg = clustered_http_config(vec![
            cluster_node(0, Some(3000)),
            cluster_node(1, Some(3001)),
        ]);
        cfg.quic.enabled = true;
        cfg.cluster.nodes[1].ports.quic = None;
        assert!(cfg.validate().is_err());
    }

    // A disabled transport never binds, so its roster port may stay unset.
    #[test]
    fn validate_accepts_cluster_node_without_port_for_disabled_quic() {
        let mut cfg = clustered_http_config(vec![
            cluster_node(0, Some(3000)),
            cluster_node(1, Some(3001)),
        ]);
        cfg.quic.enabled = false;
        cfg.cluster.nodes[1].ports.quic = None;
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn validate_accepts_cluster_http_with_configured_jwt_secrets() {
        let mut cfg = clustered_http_config(vec![
            cluster_node(0, Some(3000)),
            cluster_node(1, Some(3001)),
        ]);
        cfg.http.jwt.encoding_secret = "0123456789abcdef0123456789abcdef".to_string();
        cfg.http.jwt.decoding_secret = "0123456789abcdef0123456789abcdef".to_string();
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn validate_accepts_cluster_http_with_cluster_auth_as_jwt_key_source() {
        let mut cfg = clustered_http_config(vec![
            cluster_node(0, Some(3000)),
            cluster_node(1, Some(3001)),
        ]);
        cfg.cluster.auth.enabled = true;
        cfg.cluster.auth.shared_secret = "0123456789abcdef0123456789abcdef".to_string();
        assert!(cfg.validate().is_ok());
    }

    fn oidc_config() -> ServerConfig {
        config_with_override(
            r#"
            [http]
            web_ui = true
            [http.oidc]
            enabled = true
            issuer = "https://idp.example.com/realms/main"
            client_id = "iggy"
            public_url = "https://iggy.example.com"
            required_claims = { hd = "example.com" }
            "#,
        )
    }

    #[test]
    fn given_complete_oidc_section_when_validating_should_accept() {
        let mut config = oidc_config();
        assert_eq!(config.http.oidc.required_claims["hd"], "example.com");
        config.validate().expect("a complete section must boot");

        config.http.jwt.not_before = config.http.jwt.clock_skew;
        config
            .validate()
            .expect("the clock skew covers this not_before");
    }

    #[test]
    fn given_shipped_config_when_reading_oidc_should_be_disabled() {
        assert!(!config_with_override("").http.oidc.enabled);
    }

    #[test]
    fn given_invalid_oidc_value_when_validating_should_reject() {
        type Edit = fn(&mut ServerConfig);
        let edits: [(&str, Edit); 18] = [
            ("no issuer", |config| config.http.oidc.issuer.clear()),
            ("issuer that is not http", |config| {
                config.http.oidc.issuer = "ftp://idp.example.com".to_owned();
            }),
            ("issuer with a query", |config| {
                config.http.oidc.issuer = "https://idp.example.com?a=b".to_owned();
            }),
            ("no display name", |config| {
                config.http.oidc.display_name = " ".to_owned();
            }),
            ("no client id", |config| config.http.oidc.client_id.clear()),
            ("no public url", |config| {
                config.http.oidc.public_url.clear();
            }),
            ("public url with a path", |config| {
                config.http.oidc.public_url = "https://iggy.example.com/iggy".to_owned();
            }),
            ("public url with a query", |config| {
                config.http.oidc.public_url = "https://iggy.example.com?a=b".to_owned();
            }),
            ("public url with credentials", |config| {
                config.http.oidc.public_url = "https://user:pass@iggy.example.com".to_owned();
            }),
            ("no openid scope", |config| {
                config.http.oidc.scopes = vec!["email".to_owned()];
            }),
            ("no username claim", |config| {
                config.http.oidc.username_claim.clear();
            }),
            ("required claim without a name", |config| {
                config
                    .http
                    .oidc
                    .required_claims
                    .extend([(String::new(), "value".to_owned())]);
            }),
            ("required claim without a value", |config| {
                config
                    .http
                    .oidc
                    .required_claims
                    .extend([("hd".to_owned(), String::new())]);
            }),
            ("web ui off", |config| config.http.web_ui = false),
            ("tokens that never expire", |config| {
                config.http.jwt.access_token_expiry = IggyExpiry::NeverExpire;
            }),
            ("tokens that are not valid at once", |config| {
                config.http.jwt.clock_skew = "5 s".parse().unwrap();
                config.http.jwt.not_before = "6 s".parse().unwrap();
            }),
            ("issuer without a host", |config| {
                config.http.oidc.issuer = "https://".to_owned();
            }),
            ("public url that is not a url", |config| {
                config.http.oidc.public_url = "iggy.example.com".to_owned();
            }),
        ];
        for (name, edit) in edits {
            let mut config = oidc_config();
            edit(&mut config);
            assert!(config.validate().is_err(), "{name} must refuse boot");
        }
    }

    #[test]
    fn given_disabled_oidc_with_invalid_values_when_validating_should_accept() {
        let mut config = oidc_config();
        config.http.oidc.enabled = false;
        config.http.oidc.issuer.clear();
        config
            .validate()
            .expect("a disabled section is not checked");
    }

    #[test]
    fn given_unknown_oidc_key_when_loading_should_fail() {
        let loaded = Figment::new()
            .merge(Toml::string(DEFAULT_CONFIG))
            .merge(Toml::string(
                "[http.oidc]\nrequired_claim = { hd = \"a\" }\n",
            ))
            .extract::<ServerConfig>();
        assert!(
            loaded.is_err(),
            "a misspelled restriction must not be dropped"
        );
    }

    #[test]
    fn given_cluster_with_oidc_when_validating_should_require_a_shared_jwt_key() {
        let mut config = clustered_http_config(vec![
            cluster_node(0, Some(3000)),
            cluster_node(1, Some(3001)),
        ]);
        config.http.web_ui = true;
        config.http.oidc = oidc_config().http.oidc;
        assert!(
            config.validate().is_err(),
            "node-local keys must refuse boot"
        );

        let mut with_jwt_secret = config.clone();
        with_jwt_secret.http.jwt.encoding_secret = "0123456789abcdef0123456789abcdef".to_owned();
        with_jwt_secret
            .validate()
            .expect("a shared JWT secret must boot");

        config.cluster.auth.enabled = true;
        config.cluster.auth.shared_secret = "0123456789abcdef0123456789abcdef".to_owned();
        config.validate().expect("a cluster PSK must boot");
    }

    #[test]
    fn given_oidc_client_secret_when_printing_the_config_should_leave_it_out() {
        let mut config = oidc_config();
        config.http.oidc.client_secret = "do-not-print".to_owned();
        let written = serde_json::to_string(&config.http).expect("the section serializes");
        assert!(written.contains("client_id"));
        assert!(!written.contains("do-not-print"));
        assert!(!config.http.to_string().contains("do-not-print"));
    }
}
