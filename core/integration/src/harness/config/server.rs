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

use super::common::{EncryptionConfig, IpAddrKind, TlsConfig};
use bon::Builder;
use std::collections::HashMap;
use std::path::PathBuf;

/// The settings of one `iggy-server` process. The harness turns them into
/// `IGGY_*` env vars of the process. TCP is always on.
#[derive(Debug, Clone, Builder)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "each bool switches one independent option of the test server, and tests set them by field name through the bon builder, so an enum would change the public config"
)]
pub struct TestServerConfig {
    /// Whether the QUIC listener runs. Default `true`.
    #[builder(default = true)]
    pub quic_enabled: bool,
    /// Whether the WebSocket listener runs. Default `true`.
    #[builder(default = true)]
    pub websocket_enabled: bool,
    /// Whether the HTTP listener runs. Default `true`.
    #[builder(default = true)]
    pub http_enabled: bool,
    /// Server-side encryption of message payloads, off when `None`.
    pub encryption: Option<EncryptionConfig>,
    /// TLS of the TCP listener, off when `None`.
    pub tls: Option<TlsConfig>,
    /// TLS of the WebSocket listener, off when `None`.
    pub websocket_tls: Option<TlsConfig>,
    /// Default `true`. It deletes nothing by itself: the delete of the test
    /// directory follows
    /// [`TestHarnessBuilder::cleanup`](crate::harness::TestHarnessBuilder::cleanup).
    #[builder(default = true)]
    pub cleanup: bool,
    /// Archive each previous process's captures before restarting. This forces
    /// file capture even when `IGGY_TEST_VERBOSE` is set.
    #[builder(default)]
    pub preserve_logs_on_restart: bool,
    /// Print complete captures on failure. Disabling this prints paths and
    /// bounded tails, and forces file capture even with `IGGY_TEST_VERBOSE`.
    #[builder(default = true)]
    pub dump_logs_on_failure: bool,
    /// The IP family of every listener. Default IPv4.
    #[builder(default)]
    pub ip_kind: IpAddrKind,
    /// Env vars of the process. They override the harness's own, and the
    /// start panics when a name matches no server config field.
    #[builder(default)]
    pub extra_envs: HashMap<String, String>,
    /// Env vars that the process does not get, neither from the test nor from
    /// the harness.
    #[builder(default)]
    pub removed_envs: Vec<String>,
    /// The server binary to run instead of the `iggy-server` that cargo
    /// built.
    #[builder(into)]
    pub executable_path: Option<String>,
    /// Working directory of the server process. Unset, the server inherits
    /// the working directory of the test, which is inside the checkout.
    #[builder(into)]
    pub current_dir: Option<PathBuf>,
    /// Bind every enabled transport to port 0 and discover the bound addresses
    /// from `runtime/current_config.toml` instead of pre-reserving ports.
    /// Single node only: a cluster roster names every port before boot.
    #[builder(default)]
    pub ephemeral_ports: bool,
}

impl Default for TestServerConfig {
    fn default() -> Self {
        Self::builder().build()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_server_config_builder() {
        let config = TestServerConfig::builder()
            .quic_enabled(false)
            .executable_path("iggy-server")
            .extra_envs(HashMap::from([("FOO".to_string(), "BAR".to_string())]))
            .build();

        assert!(!config.quic_enabled);
        assert_eq!(config.executable_path.as_deref(), Some("iggy-server"));
        assert_eq!(config.extra_envs.get("FOO"), Some(&"BAR".to_string()));
    }

    #[test]
    fn test_server_config_defaults() {
        let config = TestServerConfig::default();
        assert!(config.quic_enabled);
        assert!(config.websocket_enabled);
        assert!(config.http_enabled);
        assert!(config.cleanup);
        assert!(!config.preserve_logs_on_restart);
        assert!(config.dump_logs_on_failure);
    }
}
