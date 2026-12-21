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

//! Settings of the processes and clients that the harness starts.

mod client;
mod common;
mod connectors_runtime;
mod jwks;
mod mcp;
mod resolve;
mod server;

pub use client::{AutoLoginConfig, ClientConfig};
pub use common::{EncryptionConfig, IpAddrKind, TlsConfig};
pub use connectors_runtime::ConnectorsRuntimeConfig;
pub use jwks::{JWKS_ISSUER_USERNAME, JwksConfig};
pub use mcp::McpConfig;
pub use resolve::{resolve_config_paths, validate_env_var_names};
pub use server::TestServerConfig;
