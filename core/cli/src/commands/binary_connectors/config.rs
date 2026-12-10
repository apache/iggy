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

use super::client::{ConnectorEndpoint, ConnectorKind};
use super::{as_array, bool_field, str_field};
use crate::commands::cli_command::{CliCommand, PRINT_TARGET};
use anyhow::Context;
use async_trait::async_trait;
use comfy_table::Table;
use iggy_common::Client;
use std::path::PathBuf;
use tracing::{Level, event};

fn configs_path(kind: ConnectorKind, key: &str) -> String {
    format!("/{}/{key}/configs", kind.path())
}

/// Lists the stored configuration versions of one connector.
pub struct GetConnectorConfigsCmd {
    kind: ConnectorKind,
    key: String,
    endpoint: ConnectorEndpoint,
}

impl GetConnectorConfigsCmd {
    /// Creates the command that lists the configurations of connector `key` of `kind`.
    #[must_use]
    pub const fn new(kind: ConnectorKind, key: String, endpoint: ConnectorEndpoint) -> Self {
        Self {
            kind,
            key,
            endpoint,
        }
    }
}

#[async_trait]
impl CliCommand for GetConnectorConfigsCmd {
    fn explain(&self) -> String {
        format!(
            "list configurations of {} {}",
            self.kind.singular(),
            self.key
        )
    }

    fn login_required(&self) -> bool {
        false
    }

    fn connection_required(&self) -> bool {
        false
    }

    async fn execute_cmd(&mut self, _client: &dyn Client) -> anyhow::Result<(), anyhow::Error> {
        let mut api = self.endpoint.connect()?;
        let configs = api
            .get_value(&configs_path(self.kind, &self.key))
            .await
            .with_context(|| {
                format!(
                    "problem getting configurations of {} {}",
                    self.kind.singular(),
                    self.key
                )
            })?;
        let configs = as_array(&configs, "configurations")?;

        if configs.is_empty() {
            event!(target: PRINT_TARGET, Level::INFO,
                "No configurations found for {} {}!", self.kind.singular(), self.key);
            return Ok(());
        }

        let mut table = Table::new();
        let _: &mut Table = table.set_header(vec!["Version", "Running", "Enabled", "Name"]);
        for config in configs {
            let _: &mut Table = table.add_row(vec![
                config.get("version").map(super::cell).unwrap_or_default(),
                bool_field(config, "active").to_string(),
                bool_field(config, "enabled").to_string(),
                str_field(config, "name").to_string(),
            ]);
        }
        event!(target: PRINT_TARGET, Level::INFO, "{table}");

        Ok(())
    }
}

/// Shows one stored configuration version of a connector, the active one by default.
pub struct GetConnectorConfigCmd {
    kind: ConnectorKind,
    key: String,
    version: Option<u64>,
    endpoint: ConnectorEndpoint,
}

impl GetConnectorConfigCmd {
    /// Creates the command that shows `version`, or the active one when unset.
    #[must_use]
    pub const fn new(
        kind: ConnectorKind,
        key: String,
        version: Option<u64>,
        endpoint: ConnectorEndpoint,
    ) -> Self {
        Self {
            kind,
            key,
            version,
            endpoint,
        }
    }
}

#[async_trait]
impl CliCommand for GetConnectorConfigCmd {
    fn explain(&self) -> String {
        let which = self.version.map_or_else(
            || "active configuration".to_string(),
            |version| format!("configuration version {version}"),
        );
        format!("get {which} of {} {}", self.kind.singular(), self.key)
    }

    fn stdout_is_data(&self) -> bool {
        true
    }

    fn login_required(&self) -> bool {
        false
    }

    fn connection_required(&self) -> bool {
        false
    }

    async fn execute_cmd(&mut self, _client: &dyn Client) -> anyhow::Result<(), anyhow::Error> {
        let mut api = self.endpoint.connect()?;
        let path = match self.version {
            Some(version) => format!("{}/{version}", configs_path(self.kind, &self.key)),
            None => format!("{}/active", configs_path(self.kind, &self.key)),
        };
        let config = api.get_value(&path).await.with_context(|| {
            format!(
                "problem getting configuration of {} {}",
                self.kind.singular(),
                self.key
            )
        })?;

        let pretty = serde_json::to_string_pretty(&config)
            .with_context(|| "problem formatting configuration as JSON")?;
        event!(target: PRINT_TARGET, Level::INFO, "{pretty}");

        Ok(())
    }
}

/// Prints the plugin section of a connector configuration.
pub struct GetConnectorPluginConfigCmd {
    kind: ConnectorKind,
    key: String,
    format: Option<String>,
    endpoint: ConnectorEndpoint,
}

impl GetConnectorPluginConfigCmd {
    /// Creates the command that prints the plugin configuration in `format`.
    #[must_use]
    pub const fn new(
        kind: ConnectorKind,
        key: String,
        format: Option<String>,
        endpoint: ConnectorEndpoint,
    ) -> Self {
        Self {
            kind,
            key,
            format,
            endpoint,
        }
    }
}

#[async_trait]
impl CliCommand for GetConnectorPluginConfigCmd {
    fn explain(&self) -> String {
        format!(
            "get plugin configuration of {} {}",
            self.kind.singular(),
            self.key
        )
    }

    fn stdout_is_data(&self) -> bool {
        true
    }

    fn login_required(&self) -> bool {
        false
    }

    fn connection_required(&self) -> bool {
        false
    }

    async fn execute_cmd(&mut self, _client: &dyn Client) -> anyhow::Result<(), anyhow::Error> {
        let mut api = self.endpoint.connect()?;
        let path = format!("{}/plugin", configs_path(self.kind, &self.key));
        let query: Vec<(&str, String)> = self
            .format
            .clone()
            .map(|format| vec![("format", format)])
            .unwrap_or_default();
        let plugin = api.get_text(&path, &query).await.with_context(|| {
            format!(
                "problem getting plugin configuration of {} {}",
                self.kind.singular(),
                self.key
            )
        })?;

        event!(target: PRINT_TARGET, Level::INFO, "{plugin}");

        Ok(())
    }
}

/// Uploads a new configuration version for a connector from a JSON file.
pub struct CreateConnectorConfigCmd {
    kind: ConnectorKind,
    key: String,
    file: Option<PathBuf>,
    endpoint: ConnectorEndpoint,
}

impl CreateConnectorConfigCmd {
    /// Creates the command that uploads the configuration in `file`.
    #[must_use]
    pub const fn new(
        kind: ConnectorKind,
        key: String,
        file: Option<PathBuf>,
        endpoint: ConnectorEndpoint,
    ) -> Self {
        Self {
            kind,
            key,
            file,
            endpoint,
        }
    }
}

#[async_trait]
impl CliCommand for CreateConnectorConfigCmd {
    fn explain(&self) -> String {
        format!(
            "create configuration for {} {}",
            self.kind.singular(),
            self.key
        )
    }

    fn stdout_is_data(&self) -> bool {
        true
    }

    fn login_required(&self) -> bool {
        false
    }

    fn connection_required(&self) -> bool {
        false
    }

    async fn execute_cmd(&mut self, _client: &dyn Client) -> anyhow::Result<(), anyhow::Error> {
        let raw = match &self.file {
            Some(file) => std::fs::read_to_string(file).with_context(|| {
                format!("problem reading configuration file {}", file.display())
            })?,
            None => std::io::read_to_string(std::io::stdin())
                .with_context(|| "problem reading configuration from stdin")?,
        };
        let body: serde_json::Value =
            serde_json::from_str(&raw).with_context(|| "problem parsing configuration as JSON")?;

        let mut api = self.endpoint.connect()?;
        let created = api
            .post_json(&configs_path(self.kind, &self.key), &body)
            .await
            .with_context(|| {
                format!(
                    "problem creating configuration for {} {}",
                    self.kind.singular(),
                    self.key
                )
            })?;

        let pretty = serde_json::to_string_pretty(&created)
            .with_context(|| "problem formatting created configuration as JSON")?;
        event!(target: PRINT_TARGET, Level::INFO, "{pretty}");

        Ok(())
    }
}

/// Deletes one stored configuration version of a connector.
pub struct DeleteConnectorConfigCmd {
    kind: ConnectorKind,
    key: String,
    version: u64,
    endpoint: ConnectorEndpoint,
}

impl DeleteConnectorConfigCmd {
    /// Creates the command that deletes `version`, or every version when unset.
    #[must_use]
    pub const fn new(
        kind: ConnectorKind,
        key: String,
        version: u64,
        endpoint: ConnectorEndpoint,
    ) -> Self {
        Self {
            kind,
            key,
            version,
            endpoint,
        }
    }
}

#[async_trait]
impl CliCommand for DeleteConnectorConfigCmd {
    fn explain(&self) -> String {
        format!(
            "delete configuration version {} of {} {}",
            self.version,
            self.kind.singular(),
            self.key
        )
    }

    fn login_required(&self) -> bool {
        false
    }

    fn connection_required(&self) -> bool {
        false
    }

    async fn execute_cmd(&mut self, _client: &dyn Client) -> anyhow::Result<(), anyhow::Error> {
        let mut api = self.endpoint.connect()?;
        let query = [("version", self.version.to_string())];
        api.delete(&configs_path(self.kind, &self.key), &query)
            .await
            .with_context(|| {
                format!(
                    "problem deleting configuration of {} {}",
                    self.kind.singular(),
                    self.key
                )
            })?;

        event!(target: PRINT_TARGET, Level::INFO,
            "configuration version {} deleted successfully for {} {}, if it was the active version the runtime activates the newest remaining one",
            self.version, self.kind.singular(), self.key);

        Ok(())
    }
}

/// Marks a stored configuration version as the one to use.
pub struct ActivateConnectorConfigCmd {
    kind: ConnectorKind,
    key: String,
    version: u64,
    endpoint: ConnectorEndpoint,
}

impl ActivateConnectorConfigCmd {
    /// Creates the command that activates `version`.
    #[must_use]
    pub const fn new(
        kind: ConnectorKind,
        key: String,
        version: u64,
        endpoint: ConnectorEndpoint,
    ) -> Self {
        Self {
            kind,
            key,
            version,
            endpoint,
        }
    }
}

#[async_trait]
impl CliCommand for ActivateConnectorConfigCmd {
    fn explain(&self) -> String {
        format!(
            "activate configuration version {} of {} {}",
            self.version,
            self.kind.singular(),
            self.key
        )
    }

    fn login_required(&self) -> bool {
        false
    }

    fn connection_required(&self) -> bool {
        false
    }

    async fn execute_cmd(&mut self, _client: &dyn Client) -> anyhow::Result<(), anyhow::Error> {
        let mut api = self.endpoint.connect()?;
        let path = format!("{}/active", configs_path(self.kind, &self.key));
        let body = serde_json::json!({ "version": self.version });
        api.put_json(&path, &body).await.with_context(|| {
            format!(
                "problem activating configuration version {} of {} {}",
                self.version,
                self.kind.singular(),
                self.key
            )
        })?;

        event!(target: PRINT_TARGET, Level::INFO,
            "configuration version {} marked active for {} {}, the running connector keeps its configuration until it restarts",
            self.version, self.kind.singular(), self.key);

        Ok(())
    }
}
