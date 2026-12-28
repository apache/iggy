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

//! TCP listener schema.

use configs::ConfigEnv;
use serde::{Deserialize, Serialize};
use std::fmt::{self, Display, Formatter};

/// The `[tcp]` section: the binary protocol listener over TCP.
#[derive(Debug, Deserialize, Serialize, Clone, ConfigEnv)]
pub struct TcpConfig {
    /// Start the TCP listener.
    pub enabled: bool,
    /// Bind address as `HOST:PORT`.
    pub address: String,
    /// TLS for the TCP listener.
    pub tls: TcpTlsConfig,
}

/// The `[tcp.tls]` section.
#[derive(Debug, Deserialize, Serialize, Clone, ConfigEnv)]
pub struct TcpTlsConfig {
    /// Serve TLS in place of plain TCP.
    pub enabled: bool,
    /// Make a temporary loopback certificate while `cert_file` does not
    /// exist. When false, `cert_file` and `key_file` must both exist.
    pub self_signed: bool,
    /// Path of the PEM certificate file, loaded when it exists.
    pub cert_file: String,
    /// Path of the PEM private key file, read with `cert_file`.
    pub key_file: String,
    /// Client certificate checks of the TLS listener.
    #[serde(default)]
    pub client_auth: TcpTlsClientAuthConfig,
}

/// Whether the TCP TLS listener asks its clients for a certificate.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ClientAuthMode {
    /// No client certificate is requested.
    #[default]
    Disabled,
    /// A client may present a certificate. A certificate that does not
    /// verify against `ca_file` ends the connection, and a client without
    /// one connects as before.
    Optional,
    /// A client without a certificate that verifies against `ca_file`
    /// cannot connect.
    Required,
}

impl Display for ClientAuthMode {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Disabled => "disabled",
            Self::Optional => "optional",
            Self::Required => "required",
        })
    }
}

/// The `[tcp.tls.client_auth]` section.
#[derive(Debug, Default, Deserialize, Serialize, Clone, ConfigEnv)]
#[serde(deny_unknown_fields)]
pub struct TcpTlsClientAuthConfig {
    /// Whether to ask clients for a certificate: `disabled`, `optional` or
    /// `required`.
    #[serde(default)]
    #[config_env(leaf)]
    pub mode: ClientAuthMode,
    /// Path of the PEM file with the CA certificates that client
    /// certificates must chain to. Needed unless `mode` is `disabled`.
    #[serde(default)]
    pub ca_file: String,
}
