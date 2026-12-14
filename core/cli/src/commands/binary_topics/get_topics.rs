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
use iggy_common::{Identifier, IggyExpiry};
use std::fmt::{self, Display, Formatter};
use tracing::{Level, event};

/// How `iggy topic list` prints the topics.
pub enum GetTopicsOutput {
    /// A table with a header row.
    Table,
    /// One line per topic, its fields separated by `|`.
    List,
    /// Pretty JSON on stdout, for scripts.
    Json,
}

impl Display for GetTopicsOutput {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Table => write!(f, "table"),
            Self::List => write!(f, "list"),
            Self::Json => write!(f, "json"),
        }?;

        Ok(())
    }
}

/// Lists the topics of a stream.
pub struct GetTopicsCmd {
    stream_id: Identifier,
    output: GetTopicsOutput,
    rows: ListRows,
}

impl GetTopicsCmd {
    /// Creates the command for stream `stream_id`, which prints `rows` in the
    /// `output` format.
    #[must_use]
    pub const fn new(stream_id: Identifier, output: GetTopicsOutput, rows: ListRows) -> Self {
        Self {
            stream_id,
            output,
            rows,
        }
    }
}

#[async_trait]
impl CliCommand for GetTopicsCmd {
    fn explain(&self) -> String {
        format!(
            "list topics from stream with ID: {} in {} mode",
            self.stream_id, self.output
        )
    }

    fn stdout_is_data(&self) -> bool {
        matches!(self.output, GetTopicsOutput::Json)
    }

    async fn execute_cmd(&mut self, client: &dyn Client) -> anyhow::Result<(), anyhow::Error> {
        let stream_id = &self.stream_id;
        let (topics, next) = self
            .rows
            .read(|query| async move { client.get_topics_page(stream_id, &query).await })
            .await
            .with_context(|| format!("Problem getting topics from stream {stream_id}"))?;

        match self.output {
            GetTopicsOutput::Table => {
                let mut table = Table::new();

                let _: &mut Table = table.set_header(vec![
                    "ID",
                    "Created",
                    "Name",
                    "Size (B)",
                    "Max Topic Size (B)",
                    "Compression",
                    "Message Expiry (s)",
                    "Messages Count",
                    "Partitions Count",
                ]);

                for topic in &topics {
                    let resolved = topic.resolved_options();
                    let _: &mut Table = table.add_row(vec![
                        format!("{}", topic.id),
                        topic.created_at.to_utc_string("%Y-%m-%d %H:%M:%S"),
                        topic.name.clone(),
                        format!("{}", topic.size),
                        format!("{}", resolved.max_topic_size),
                        resolved.compression_algorithm.to_string(),
                        match resolved.message_expiry {
                            IggyExpiry::NeverExpire => String::from("unlimited"),
                            IggyExpiry::ServerDefault => String::from("server_default"),
                            IggyExpiry::ExpireDuration(value) => format!("{value}"),
                        },
                        format!("{}", topic.messages_count),
                        format!("{}", topic.partitions_count),
                    ]);
                }

                event!(target: PRINT_TARGET, Level::INFO, "{table}");
            }
            GetTopicsOutput::List => {
                for topic in &topics {
                    let resolved = topic.resolved_options();
                    event!(target: PRINT_TARGET, Level::INFO,
                            "{}|{}|{}|{}|{}|{}|{}|{}|{}",
                            topic.id,
                            topic.created_at.to_utc_string("%Y-%m-%d %H:%M:%S"),
                            topic.name,
                            topic.size,
                            resolved.max_topic_size,
                            resolved.compression_algorithm.to_string(),
                            match resolved.message_expiry {
                    IggyExpiry::NeverExpire => String::from("unlimited"),
                    IggyExpiry::ServerDefault => String::from("server_default"),
                    IggyExpiry::ExpireDuration(value) => format!("{value}"),
                            },
                            topic.messages_count,
                            topic.partitions_count
                        );
                }
            }
            GetTopicsOutput::Json => return self.rows.print_json(topics, next),
        }
        print_next(next);

        Ok(())
    }
}
