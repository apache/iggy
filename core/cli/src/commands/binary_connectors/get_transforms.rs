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
use super::{as_array, cell, str_field};
use crate::commands::cli_command::{CliCommand, PRINT_TARGET};
use anyhow::Context;
use async_trait::async_trait;
use comfy_table::Table;
use iggy_common::Client;
use tracing::{Level, event};

/// Lists the transforms applied by one connector.
pub struct GetTransformsCmd {
    kind: ConnectorKind,
    key: String,
    endpoint: ConnectorEndpoint,
}

impl GetTransformsCmd {
    /// Creates the command that lists the transforms of connector `key` of `kind`.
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
impl CliCommand for GetTransformsCmd {
    fn explain(&self) -> String {
        format!("get transforms of {} {}", self.kind.singular(), self.key)
    }

    fn login_required(&self) -> bool {
        false
    }

    fn connection_required(&self) -> bool {
        false
    }

    async fn execute_cmd(&mut self, _client: &dyn Client) -> anyhow::Result<(), anyhow::Error> {
        let mut api = self.endpoint.connect()?;
        let path = format!("/{}/{}/transforms", self.kind.path(), self.key);
        let transforms = api.get_value(&path).await.with_context(|| {
            format!(
                "problem getting transforms of {} {}",
                self.kind.singular(),
                self.key
            )
        })?;
        let transforms = as_array(&transforms, "transforms")?;

        if transforms.is_empty() {
            event!(target: PRINT_TARGET, Level::INFO,
                "No transforms found for {} {}!", self.kind.singular(), self.key);
            return Ok(());
        }

        let mut table = Table::new();
        let _: &mut Table = table.set_header(vec!["Type", "Config"]);
        for transform in transforms {
            let _: &mut Table = table.add_row(vec![
                str_field(transform, "type").to_string(),
                transform.get("config").map(cell).unwrap_or_default(),
            ]);
        }
        event!(target: PRINT_TARGET, Level::INFO, "{table}");

        Ok(())
    }
}
