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

use crate::commands::binary_consumer_offsets::consumer_info;
use crate::commands::cli_command::{CliCommand, PRINT_TARGET};
use anyhow::Context;
use async_trait::async_trait;
use comfy_table::Table;
use iggy_common::Client;
use iggy_common::{Consumer, ConsumerKind, Identifier};
use tracing::{Level, event};

/// Prints the stored offset of a consumer in one partition.
pub struct GetConsumerOffsetCmd {
    consumer: Consumer,
    stream_id: Identifier,
    topic_id: Identifier,
    partition_id: u32,
}

impl GetConsumerOffsetCmd {
    /// Creates the command for the consumer `consumer_id` of `kind`, in
    /// partition `partition_id` of topic `topic_id` in stream `stream_id`.
    #[must_use]
    pub const fn new(
        consumer_id: Identifier,
        stream_id: Identifier,
        topic_id: Identifier,
        partition_id: u32,
        kind: ConsumerKind,
    ) -> Self {
        Self {
            consumer: Consumer {
                kind,
                id: consumer_id,
            },
            stream_id,
            topic_id,
            partition_id,
        }
    }

    /// Names the consumer for messages, for example `consumer with ID: 1`.
    #[must_use]
    pub fn get_consumer_info(&self) -> String {
        consumer_info(&self.consumer)
    }
}

#[async_trait]
impl CliCommand for GetConsumerOffsetCmd {
    fn explain(&self) -> String {
        format!(
            "get consumer offset for {} for stream with ID: {} and topic with ID: {} and partition with ID: {}",
            self.get_consumer_info(),
            self.stream_id,
            self.topic_id,
            self.partition_id,
        )
    }

    async fn execute_cmd(&mut self, client: &dyn Client) -> anyhow::Result<(), anyhow::Error> {
        let consumer_offset = client.get_consumer_offset(&self.consumer, &self.stream_id, &self.topic_id, Some(self.partition_id)).await.with_context(|| {
            format!(
                "Problem getting consumer offset for {} for stream with ID: {} and topic with ID: {} and partition with ID: {}",
                self.get_consumer_info(), self.stream_id, self.topic_id, self.partition_id
            )
        })?;

        let Some(consumer_offset) = consumer_offset else {
            event!(target: PRINT_TARGET, Level::INFO, "Consumer offset for {} for stream with ID: {} and topic with ID: {} and partition with ID: {} was not found", self.get_consumer_info(), self.stream_id, self.topic_id, self.partition_id);
            return Ok(());
        };

        let mut table = Table::new();

        let _: &mut Table = table
            .set_header(vec!["Property", "Value"])
            .add_row(vec![
                "Consumer ID",
                format!("{}", self.consumer.id).as_str(),
            ])
            .add_row(vec!["Stream ID", format!("{}", self.stream_id).as_str()])
            .add_row(vec!["Topic ID", format!("{}", self.topic_id).as_str()])
            .add_row(vec![
                "Partition ID",
                format!("{}", consumer_offset.partition_id).as_str(),
            ])
            .add_row(vec![
                "Current offset",
                format!("{}", consumer_offset.current_offset).as_str(),
            ])
            .add_row(vec![
                "Stored offset",
                format!("{}", consumer_offset.stored_offset).as_str(),
            ]);

        event!(target: PRINT_TARGET, Level::INFO, "{table}");

        Ok(())
    }
}
