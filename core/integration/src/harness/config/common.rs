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

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::path::PathBuf;

/// The IP family of the loopback addresses that the harness binds and
/// reserves ports on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum IpAddrKind {
    /// `127.0.0.1`, the default.
    #[default]
    V4,
    /// `::1`.
    V6,
}

impl IpAddrKind {
    /// The loopback address of this family, which every harness listener binds.
    #[must_use]
    pub const fn loopback(self) -> IpAddr {
        match self {
            Self::V4 => IpAddr::V4(Ipv4Addr::LOCALHOST),
            Self::V6 => IpAddr::V6(Ipv6Addr::LOCALHOST),
        }
    }
}

/// Server-side encryption of message payloads. The server gets
/// `IGGY_ENCRYPTION_ENABLED=true` and the key, unless the test set either env
/// var itself.
#[derive(Debug, Clone)]
pub struct EncryptionConfig {
    /// The key, passed as `IGGY_ENCRYPTION_KEY`.
    pub key: String,
}

impl EncryptionConfig {
    /// Encryption with `key`.
    pub fn new(key: impl Into<String>) -> Self {
        Self { key: key.into() }
    }
}

/// TLS of the server's TCP or WebSocket listener. The server gets it as
/// `IGGY_TCP_TLS_*` or `IGGY_WEBSOCKET_TLS_*` env vars.
#[derive(Debug, Clone)]
pub struct TlsConfig {
    /// The directory of `test_cert.pem` and `test_key.pem`. When
    /// `generate_certs` is set, the harness uses the directory of the
    /// generated certificates instead.
    pub cert_dir: PathBuf,
    /// The server name of the certificate. The harness does not read it: its
    /// clients use `localhost`.
    pub domain: String,
    /// Whether a client validates the server certificate. The harness does not
    /// read it: its clients validate unless `self_signed` is set.
    pub validate_certificate: bool,
    /// The server makes its own certificate at start, and no CA file exists.
    pub self_signed: bool,
    /// The harness writes a CA and a server certificate before the server
    /// starts.
    pub generate_certs: bool,
}

impl TlsConfig {
    /// Create a `TlsConfig` with custom certificates.
    pub fn new(cert_dir: impl Into<PathBuf>, domain: impl Into<String>, validate: bool) -> Self {
        Self {
            cert_dir: cert_dir.into(),
            domain: domain.into(),
            validate_certificate: validate,
            self_signed: false,
            generate_certs: false,
        }
    }

    /// Create a `TlsConfig` for server-generated self-signed certificates.
    /// The server will generate the certificates automatically.
    /// Client cannot validate these certs as no CA file is available.
    #[must_use]
    pub fn self_signed() -> Self {
        Self {
            cert_dir: PathBuf::new(),
            domain: "localhost".to_string(),
            validate_certificate: false,
            self_signed: true,
            generate_certs: false,
        }
    }

    /// Create a `TlsConfig` that generates test certificates during harness setup.
    /// The generated CA cert can be used by clients for certificate validation.
    #[must_use]
    pub fn generated() -> Self {
        Self {
            cert_dir: PathBuf::new(), // Will be set by ServerHandle during setup
            domain: "localhost".to_string(),
            validate_certificate: true,
            self_signed: false,
            generate_certs: true,
        }
    }

    /// Get the CA certificate path for client use.
    /// Returns None for self-signed mode (no CA file available).
    #[must_use]
    pub fn ca_cert_path(&self) -> Option<PathBuf> {
        if self.self_signed || self.cert_dir.as_os_str().is_empty() {
            None
        } else {
            Some(self.cert_dir.join("test_cert.pem"))
        }
    }
}
