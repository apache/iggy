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

use crate::commands::binary_streams::get_stream::encryption_source;
use crate::commands::cli_command::{CliCommand, PRINT_TARGET};
use crate::commands::utils::list_rows::{ListRows, print_next};
use anyhow::Context;
use async_trait::async_trait;
use comfy_table::Table;
use iggy_common::Client;
use tracing::{Level, event};

/// How `iggy stream list` prints the streams.
pub enum GetStreamsOutput {
    /// A table with a header row.
    Table,
    /// One line per stream, its fields separated by `|`.
    List,
    /// Pretty JSON on stdout, for scripts.
    Json,
}

/// Lists the streams.
pub struct GetStreamsCmd {
    output: GetStreamsOutput,
    rows: ListRows,
}

impl GetStreamsCmd {
    /// Creates the command that prints `rows` in the `output` format.
    #[must_use]
    pub const fn new(output: GetStreamsOutput, rows: ListRows) -> Self {
        Self { output, rows }
    }
}

impl Default for GetStreamsCmd {
    fn default() -> Self {
        Self {
            output: GetStreamsOutput::Table,
            rows: ListRows::default(),
        }
    }
}

#[async_trait]
impl CliCommand for GetStreamsCmd {
    fn explain(&self) -> String {
        let mode = match self.output {
            GetStreamsOutput::Table => "table",
            GetStreamsOutput::List => "list",
            GetStreamsOutput::Json => "json",
        };
        format!("list streams in {mode} mode")
    }

    fn stdout_is_data(&self) -> bool {
        matches!(self.output, GetStreamsOutput::Json)
    }

    async fn execute_cmd(&mut self, client: &dyn Client) -> anyhow::Result<(), anyhow::Error> {
        let (streams, next) = self
            .rows
            .read(|query| async move { client.get_streams_page(&query).await })
            .await
            .with_context(|| String::from("Problem getting list of streams"))?;

        if streams.is_empty() && !self.stdout_is_data() {
            event!(target: PRINT_TARGET, Level::INFO, "No streams found!");
            return Ok(());
        }

        match self.output {
            GetStreamsOutput::Table => {
                let mut table = Table::new();

                let _: &mut Table = table.set_header(vec![
                    "ID",
                    "Created",
                    "Name",
                    "Size (B)",
                    "Messages",
                    "Topics",
                    "Encryption",
                    "Origin",
                ]);

                for stream in &streams {
                    let _: &mut Table = table.add_row(vec![
                        format!("{}", stream.id),
                        format!("{}", stream.created_at),
                        stream.name.clone(),
                        format!("{}", stream.size),
                        format!("{}", stream.messages_count),
                        format!("{}", stream.topics_count),
                        encryption_source(stream.encryption_key_source()).to_owned(),
                        stream.shadow_origin().unwrap_or_else(|| "-".to_owned()),
                    ]);
                }

                event!(target: PRINT_TARGET, Level::INFO, "{table}");
            }
            GetStreamsOutput::List => {
                for stream in &streams {
                    event!(target: PRINT_TARGET, Level::INFO,
                        "{}|{}|{}|{}|{}|{}|{}|{}",
                        stream.id,
                        stream.created_at,
                        stream.name,
                        stream.size,
                        stream.messages_count,
                        stream.topics_count,
                        encryption_source(stream.encryption_key_source()),
                        stream.shadow_origin().as_deref().unwrap_or("-")
                    );
                }
            }
            GetStreamsOutput::Json => return self.rows.print_json(streams, next),
        }
        print_next(next);

        Ok(())
    }
}
