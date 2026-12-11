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

use crate::commands::cli_command::{CliCommand, PRINT_TARGET};
use anyhow::Context;
use async_trait::async_trait;
use iggy_common::Client;
use tracing::{Level, event};

/// Retires a geo peer whose datacenter never returns.
pub struct RetireGeoOriginCmd {
    origin: String,
}

impl RetireGeoOriginCmd {
    /// Creates the command for the peer with the origin name `origin`.
    #[must_use]
    pub const fn new(origin: String) -> Self {
        Self { origin }
    }
}

#[async_trait]
impl CliCommand for RetireGeoOriginCmd {
    fn explain(&self) -> String {
        format!("retire geo origin: {}", self.origin)
    }

    async fn execute_cmd(&mut self, client: &dyn Client) -> anyhow::Result<(), anyhow::Error> {
        client
            .retire_geo_origin(&self.origin)
            .await
            .with_context(|| format!("Problem retiring geo origin: {}", self.origin))?;

        event!(target: PRINT_TARGET, Level::INFO, "Geo origin: {} retired", self.origin);

        Ok(())
    }
}
