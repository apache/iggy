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
use comfy_table::{Table, presets::ASCII_NO_BORDERS};
use iggy_common::Client;
use iggy_common::Identifier;
use tracing::{Level, event};

/// Prints one consumer group of a topic.
#[expect(
    clippy::struct_field_names,
    reason = "the fields are the three ids that `Client::get_consumer_group` takes"
)]
pub struct GetConsumerGroupCmd {
    stream_id: Identifier,
    topic_id: Identifier,
    group_id: Identifier,
}

impl GetConsumerGroupCmd {
    /// Creates the command for the group `consumer_group_id` in topic
    /// `topic_id` of stream `stream_id`.
    #[must_use]
    pub const fn new(
        stream_id: Identifier,
        topic_id: Identifier,
        consumer_group_id: Identifier,
    ) -> Self {
        Self {
            stream_id,
            topic_id,
            group_id: consumer_group_id,
        }
    }
}

#[async_trait]
impl CliCommand for GetConsumerGroupCmd {
    fn explain(&self) -> String {
        format!(
            "get consumer group with ID: {} for topic with ID: {} and stream with ID: {}",
            self.group_id, self.topic_id, self.stream_id,
        )
    }

    async fn execute_cmd(&mut self, client: &dyn Client) -> anyhow::Result<(), anyhow::Error> {
        let consumer_group = client
            .get_consumer_group(&self.stream_id, &self.topic_id, &self.group_id)
            .await
            .with_context(|| {
                format!(
                    "Problem getting consumer group with ID: {} for topic with ID: {} and stream with ID: {}",
                    self.group_id, self.topic_id, self.stream_id
                )
            })?;

        let Some(consumer_group) = consumer_group else {
            event!(target: PRINT_TARGET, Level::INFO, "Consumer group with ID: {} was not found", self.group_id);
            return Ok(());
        };

        let mut table = Table::new();

        let _: &mut Table = table
            .set_header(vec!["Property", "Value"])
            .add_row(vec![
                "Consumer group id",
                format!("{}", consumer_group.id).as_str(),
            ])
            .add_row(vec!["Consumer group name", consumer_group.name.as_str()])
            .add_row(vec![
                "Partitions count",
                format!("{}", consumer_group.partitions_count).as_str(),
            ])
            .add_row(vec![
                "Members count",
                format!("{}", consumer_group.members_count).as_str(),
            ]);

        if consumer_group.members_count > 0 {
            let mut members_table = Table::new();
            let _: &mut Table = members_table.load_style(ASCII_NO_BORDERS).set_header(vec![
                "Member id",
                "Partitions count",
                "Partitions",
            ]);
            for member in consumer_group.members {
                let _: &mut Table = members_table.add_row(vec![
                    format!("{}", member.id).as_str(),
                    format!("{}", member.partitions_count).as_str(),
                    member
                        .partitions
                        .iter()
                        .map(|i| format!("{i}"))
                        .collect::<Vec<String>>()
                        .join(", ")
                        .as_str(),
                ]);
            }
            let _: &mut Table = table.add_row(vec!["Members", members_table.to_string().as_str()]);
        }

        event!(target: PRINT_TARGET, Level::INFO,"{table}");

        Ok(())
    }
}
