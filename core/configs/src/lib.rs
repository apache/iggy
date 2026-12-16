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

//! Configuration of `iggy-server`, `iggy-mcp` and the connectors runtime.
//!
//! The crate holds the config types with their defaults and validation, and
//! the loader: [`FileConfigProvider`] merges the embedded defaults, the TOML
//! file and the environment, where [`TypedEnvProvider`] maps each
//! environment variable to one config key. `#[derive(ConfigEnv)]` builds that
//! mapping from the field names.

extern crate self as configs;

mod common;
mod configs_impl;
mod server_config;
pub use common::{COMPONENT, defaults, displays, http, system, validators};
pub use configs_derive::ConfigEnv;
pub use configs_impl::{
    CONNECTORS_CONFIG_PATH_ENV, CONNECTORS_ENV_PATH_ENV, CONNECTORS_RUNTIME_ENV_VARS,
    ConfigEnvMappings, ConfigProvider, ConfigurationError, ConfigurationType,
    DisplayFromStrOrNumber, EnvVarMapping, EnvVarTemplate, FileConfigProvider, MCP_CONFIG_PATH_ENV,
    MCP_ENV_PATH_ENV, MCP_RUNTIME_ENV_VARS, PLUGIN_CONFIG_ENV_SEGMENT, RelocatedKey,
    RelocatedTarget, TypedEnvProvider, expand_env_templates, parse_env_value_to_json,
    print_env_var_names,
};
pub use server_config::{
    cluster, external_auth, geo, geo_link, ipc, message_bus, metadata, partition, quic, server,
    sharding, tcp, tiered_storage, websocket,
};
