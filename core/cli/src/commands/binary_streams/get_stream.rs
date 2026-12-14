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

use crate::commands::cli_command::{CliCommand, PRINT_TARGET, print_json};
use anyhow::{Context, bail};
use async_trait::async_trait;
use comfy_table::Table;
use iggy_common::Client;
use iggy_common::Identifier;
use iggy_common::StreamEncryptionSource;
use tracing::{Level, event};

/// How `iggy stream get` prints the stream.
pub enum GetStreamOutput {
    /// A table with a header row.
    Table,
    /// Pretty JSON on stdout, for scripts.
    Json,
}

/// Prints one stream.
pub struct GetStreamCmd {
    stream_id: Identifier,
    output: GetStreamOutput,
}

impl GetStreamCmd {
    /// Creates the command for the stream `stream_id`, which prints in the
    /// `output` format.
    #[must_use]
    pub const fn new(stream_id: Identifier, output: GetStreamOutput) -> Self {
        Self { stream_id, output }
    }
}

#[async_trait]
impl CliCommand for GetStreamCmd {
    fn explain(&self) -> String {
        format!("get stream with ID: {}", self.stream_id)
    }

    fn stdout_is_data(&self) -> bool {
        matches!(self.output, GetStreamOutput::Json)
    }

    async fn execute_cmd(&mut self, client: &dyn Client) -> anyhow::Result<(), anyhow::Error> {
        let stream = client
            .get_stream(&self.stream_id)
            .await
            .with_context(|| format!("Problem getting stream with ID: {}", self.stream_id))?;

        let Some(stream) = stream else {
            if self.stdout_is_data() {
                bail!("Stream with ID: {} was not found", self.stream_id);
            }
            event!(target: PRINT_TARGET, Level::INFO, "Stream with ID: {} was not found", self.stream_id);
            return Ok(());
        };

        if self.stdout_is_data() {
            return print_json(&stream);
        }

        let mut table = Table::new();

        let _: &mut Table = table
            .set_header(vec!["Property", "Value"])
            .add_row(vec!["Stream ID", format!("{}", stream.id).as_str()])
            .add_row(vec!["Created", format!("{}", stream.created_at).as_str()])
            .add_row(vec!["Stream name", stream.name.as_str()]);
        if let Some(origin) = stream.shadow_origin() {
            let _: &mut Table = table.add_row(vec!["Origin", origin.as_str()]);
        }
        let _: &mut Table = table
            .add_row(vec!["Stream size", format!("{}", stream.size).as_str()])
            .add_row(vec![
                "Stream message count",
                format!("{}", stream.messages_count).as_str(),
            ])
            .add_row(vec![
                "Stream topics count",
                format!("{}", stream.topics_count).as_str(),
            ])
            .add_row(vec![
                "Encryption source",
                encryption_source(stream.encryption_key_source()),
            ]);
        if let Some(fingerprint) = stream.encryption_key_fingerprint() {
            let _: &mut Table = table.add_row(vec!["Key fingerprint", fingerprint.as_str()]);
        }
        let kek_fingerprints = stream.encryption_kek_fingerprints();
        if !kek_fingerprints.is_empty() {
            let _: &mut Table = table.add_row(vec![
                "KEK fingerprints",
                kek_fingerprints.join(", ").as_str(),
            ]);
        }

        event!(target: PRINT_TARGET, Level::INFO, "{table}");

        Ok(())
    }
}

/// The server reports `none` for a plaintext stream, so a missing or unparsed
/// source is unknown, never plaintext.
pub(crate) fn encryption_source(source: Option<StreamEncryptionSource>) -> &'static str {
    source.map_or("unknown", Into::into)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn given_missing_or_unparsed_key_source_when_rendering_should_print_unknown() {
        assert_eq!(encryption_source(None), "unknown");
        assert_eq!(
            encryption_source(Some(StreamEncryptionSource::None)),
            "none"
        );
    }
}
