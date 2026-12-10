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
}
