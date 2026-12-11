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
use crate::commands::utils::list_rows::{ListRows, print_next};
use anyhow::Context;
use async_trait::async_trait;
use comfy_table::Table;
use iggy_common::Client;
use tracing::{Level, event};

/// How `iggy user list` prints the users.
pub enum GetUsersOutput {
    /// A table with a header row.
    Table,
    /// One line per user, its fields separated by `|`.
    List,
}

/// Lists the users.
pub struct GetUsersCmd {
    output: GetUsersOutput,
    rows: ListRows,
}

impl GetUsersCmd {
    /// Creates the command that prints `rows` in the `output` format.
    #[must_use]
    pub const fn new(output: GetUsersOutput, rows: ListRows) -> Self {
        Self { output, rows }
    }
}

impl Default for GetUsersCmd {
    fn default() -> Self {
        Self {
            output: GetUsersOutput::Table,
            rows: ListRows::default(),
        }
    }
}

#[async_trait]
impl CliCommand for GetUsersCmd {
    fn explain(&self) -> String {
        let mode = match self.output {
            GetUsersOutput::Table => "table",
            GetUsersOutput::List => "list",
        };
        format!("list users in {mode} mode")
    }

    async fn execute_cmd(&mut self, client: &dyn Client) -> anyhow::Result<(), anyhow::Error> {
        let (users, next) = self
            .rows
            .read(|query| async move { client.get_users_page(&query).await })
            .await
            .with_context(|| String::from("Problem getting list of users"))?;

        if users.is_empty() {
            event!(target: PRINT_TARGET, Level::INFO, "No users found!");
            return Ok(());
        }

        match self.output {
            GetUsersOutput::Table => {
                let mut table = Table::new();

                let _: &mut Table = table.set_header(vec!["ID", "Created", "Status", "Username"]);

                for user in &users {
                    let _: &mut Table = table.add_row(vec![
                        format!("{}", user.id),
                        user.created_at.to_local_string("%Y-%m-%d %H:%M:%S"),
                        user.status.clone().to_string(),
                        user.username.clone(),
                    ]);
                }

                event!(target: PRINT_TARGET, Level::INFO, "{table}");
            }
            GetUsersOutput::List => {
                for user in &users {
                    event!(target: PRINT_TARGET, Level::INFO,
                        "{}|{}|{}|{}",
                        user.id,
                        user.created_at.to_local_string("%Y-%m-%d %H:%M:%S"),
                        user.status.clone().to_string(),
                        user.username.clone(),
                    );
                }
            }
        }
        print_next(next);

        Ok(())
    }
}
