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
use comfy_table::Table;
use iggy_common::Client;
use tracing::{Level, event};

/// How `iggy pat list` prints the tokens.
pub enum GetPersonalAccessTokensOutput {
    /// A table with a header row.
    Table,
    /// One line per token, its fields separated by `|`.
    List,
}

/// Lists the personal access tokens of the signed-in user.
pub struct GetPersonalAccessTokensCmd {
    output: GetPersonalAccessTokensOutput,
}

impl GetPersonalAccessTokensCmd {
    /// Creates the command that prints in the `output` format.
    #[must_use]
    pub const fn new(output: GetPersonalAccessTokensOutput) -> Self {
        Self { output }
    }
}

#[async_trait]
impl CliCommand for GetPersonalAccessTokensCmd {
    fn explain(&self) -> String {
        let mode = match self.output {
            GetPersonalAccessTokensOutput::Table => "table",
            GetPersonalAccessTokensOutput::List => "list",
        };
        format!("list personal access tokens in {mode} mode")
    }

    async fn execute_cmd(&mut self, client: &dyn Client) -> anyhow::Result<(), anyhow::Error> {
        let tokens = client
            .get_personal_access_tokens()
            .await
            .with_context(|| String::from("Problem getting list of personal access tokens"))?;

        match self.output {
            GetPersonalAccessTokensOutput::Table => {
                let mut table = Table::new();

                let _: &mut Table = table.set_header(vec!["Name", "Token Expiry Time"]);

                for token in &tokens {
                    let _: &mut Table = table.add_row(vec![
                        token.name.clone(),
                        token.expiry_at.map_or_else(
                            || String::from("unlimited"),
                            |value| value.to_local_string("%Y-%m-%d %H:%M:%S"),
                        ),
                    ]);
                }

                event!(target: PRINT_TARGET, Level::INFO, "{table}");
            }
            GetPersonalAccessTokensOutput::List => {
                for token in &tokens {
                    event!(target: PRINT_TARGET, Level::INFO,
                        "{}|{}",
                        token.name,
                        token.expiry_at.map_or_else(
                            || String::from("unlimited"),
                            |value| value.to_local_string("%Y-%m-%d %H:%M:%S"),
                        ),
                    );
                }
            }
        }

        Ok(())
    }
}
