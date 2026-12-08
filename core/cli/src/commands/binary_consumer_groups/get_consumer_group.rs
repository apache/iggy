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

use std::collections::HashMap;

use crate::commands::cli_command::{CliCommand, PRINT_TARGET};
use anyhow::Context;
use async_trait::async_trait;
use comfy_table::{Table, presets::ASCII_NO_BORDERS};
use futures_util::stream::{self, StreamExt};
use iggy_common::Client;
use iggy_common::{
    BINARY_OPERATION_TIMEOUT, Consumer, ConsumerGroupDetails, ConsumerOffsetInfo, Identifier,
    Partition, TopicDetails,
};
use tokio::time::{Instant, timeout_at};
use tracing::{Level, event};

const ABSENT_CELL: &str = "-";
const ERROR_CELL: &str = "error";
const OFFSET_READ_CONCURRENCY: usize = 8;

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

        // The group, topic, and offset reads are separate calls, not one snapshot.
        // Stream and topic ids are reused after a delete and recreate. The numeric
        // group id keeps a recreated name from mixing two groups' offsets.
        let consumer = Consumer::group(Identifier::numeric(consumer_group.id)?);
        let owners: HashMap<u32, u32> = consumer_group
            .members
            .iter()
            .flat_map(|member| {
                member
                    .partitions
                    .iter()
                    .map(|partition_id| (*partition_id, member.id))
            })
            .collect();
        let members_table = members_table(&consumer_group);

        let topic = match load_topic(client, &self.stream_id, &self.topic_id).await {
            Ok(topic) => topic,
            Err(error) => {
                log_consumer_group(&consumer_group, members_table.as_ref(), None);
                return Err(error);
            }
        };

        let mut partitions_table = Table::new();
        partitions_table.load_style(ASCII_NO_BORDERS);
        partitions_table.set_header(vec![
            "Partition",
            "Member",
            "Current offset",
            "Stored offset",
            "Lag",
        ]);

        let topic_id = Identifier::numeric(topic.id)?;
        let partitions = topic.partitions;
        let partition_ids: Vec<u32> = partitions.iter().map(|partition| partition.id).collect();
        // Each binary call starts its own 30s budget. One deadline covers every
        // partition read, so a hung server cannot stall the command once per partition.
        let deadline = Instant::now() + BINARY_OPERATION_TIMEOUT;
        let stream_id = self.stream_id.clone();
        let group_label = self.group_id.clone();
        let topic_label = self.topic_id.clone();
        let replies = stream::iter(partition_ids)
            .map(|partition_id| {
                let consumer = consumer.clone();
                let stream_id = stream_id.clone();
                let topic_id = topic_id.clone();
                let group_label = group_label.clone();
                let topic_label = topic_label.clone();
                async move {
                    let context = format!(
                        "Problem getting consumer offset for consumer group with ID: {group_label} for stream with ID: {stream_id} and topic with ID: {topic_label} and partition with ID: {partition_id}"
                    );
                    // timeout_at polls the call before the timer, so a read that
                    // is already past the shared deadline would still be sent.
                    if Instant::now() >= deadline {
                        return Err(anyhow::anyhow!("timed out").context(context));
                    }
                    match timeout_at(
                        deadline,
                        client.get_consumer_offset(
                            &consumer,
                            &stream_id,
                            &topic_id,
                            Some(partition_id),
                        ),
                    )
                    .await
                    {
                        Ok(result) => result.context(context),
                        Err(_elapsed) => Err(anyhow::anyhow!("timed out").context(context)),
                    }
                }
            })
            .buffered(OFFSET_READ_CONCURRENCY)
            .collect()
            .await;
        let (rows, offset_error) = partition_rows(partitions, &owners, replies);
        for row in rows {
            partitions_table.add_row(row);
        }

        log_consumer_group(
            &consumer_group,
            members_table.as_ref(),
            Some(&partitions_table),
        );

        if let Some(error) = offset_error {
            return Err(error);
        }
        Ok(())
    }
}

fn log_consumer_group(
    consumer_group: &ConsumerGroupDetails,
    members: Option<&Table>,
    partitions: Option<&Table>,
) {
    let mut table = Table::new();
    table.set_header(vec!["Property", "Value"]);
    table.add_row(vec![
        "Consumer group id",
        format!("{}", consumer_group.id).as_str(),
    ]);
    table.add_row(vec!["Consumer group name", consumer_group.name.as_str()]);
    table.add_row(vec![
        "Partitions count",
        format!("{}", consumer_group.partitions_count).as_str(),
    ]);
    table.add_row(vec![
        "Members count",
        format!("{}", consumer_group.members_count).as_str(),
    ]);
    if let Some(members) = members {
        table.add_row(vec!["Members", members.to_string().as_str()]);
    }
    // The members cell lists every assigned partition. A partition table in
    // the same property table would pad each of its rows out to that width.
    event!(target: PRINT_TARGET, Level::INFO, "{table}");
    if let Some(partitions) = partitions {
        event!(target: PRINT_TARGET, Level::INFO, "{partitions}");
    }
}

fn members_table(consumer_group: &ConsumerGroupDetails) -> Option<Table> {
    if consumer_group.members_count == 0 {
        return None;
    }
    let mut members_table = Table::new();
    members_table.load_style(ASCII_NO_BORDERS);
    members_table.set_header(vec!["Member id", "Partitions count", "Partitions"]);
    for member in &consumer_group.members {
        members_table.add_row(vec![
            format!("{}", member.id).as_str(),
            format!("{}", member.partitions_count).as_str(),
            member
                .partitions
                .iter()
                .map(|partition_id| format!("{partition_id}"))
                .collect::<Vec<String>>()
                .join(", ")
                .as_str(),
        ]);
    }
    Some(members_table)
}

async fn load_topic(
    client: &dyn Client,
    stream_id: &Identifier,
    topic_id: &Identifier,
) -> anyhow::Result<TopicDetails> {
    client
        .get_topic(stream_id, topic_id)
        .await
        .with_context(|| {
            format!("Problem getting topic with ID: {topic_id} in stream with ID: {stream_id}")
        })?
        .with_context(|| {
            format!("Topic with ID: {topic_id} in stream with ID: {stream_id} was not found")
        })
}

fn partition_rows(
    partitions: Vec<Partition>,
    owners: &HashMap<u32, u32>,
    replies: Vec<Result<Option<ConsumerOffsetInfo>, anyhow::Error>>,
) -> (Vec<Vec<String>>, Option<anyhow::Error>) {
    let mut paired: Vec<_> = partitions.into_iter().zip(replies).collect();
    paired.sort_by_key(|(partition, _)| partition.id);
    let mut first_error = None;
    let mut rows = Vec::with_capacity(paired.len());
    for (partition, reply) in paired {
        let member = owners
            .get(&partition.id)
            .map(|member_id| member_id.to_string())
            .unwrap_or_else(|| ABSENT_CELL.to_owned());
        let (current_offset, stored_offset, lag) = match reply {
            Ok(Some(offset_info)) => {
                // The topic head is an earlier read. This reply samples the
                // head and the stored offset together. Recovery can keep a
                // stored offset above that head when acked messages were
                // not flushed, and subtracting then underflows.
                let lag = offset_info
                    .current_offset
                    .saturating_sub(offset_info.stored_offset);
                (
                    offset_info.current_offset.to_string(),
                    offset_info.stored_offset.to_string(),
                    lag.to_string(),
                )
            }
            // The empty reply drops the primary head. Local topic counters
            // stay 0 until a report, so they are not the lag.
            Ok(None) => repeated_cell(ABSENT_CELL),
            Err(error) => {
                if first_error.is_none() {
                    first_error = Some(error);
                }
                repeated_cell(ERROR_CELL)
            }
        };
        rows.push(vec![
            partition.id.to_string(),
            member,
            current_offset,
            stored_offset,
            lag,
        ]);
    }
    (rows, first_error)
}

fn repeated_cell(cell: &str) -> (String, String, String) {
    (cell.to_owned(), cell.to_owned(), cell.to_owned())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use iggy_common::{
        ConsumerOffsetInfo, IggyByteSize, IggyTimestamp, Partition, PartitionContext,
    };

    use super::{ABSENT_CELL, ERROR_CELL, partition_rows};

    fn partition(id: u32) -> Partition {
        Partition {
            id,
            created_at: IggyTimestamp::zero(),
            segments_count: 1,
            current_offset: 0,
            size: IggyByteSize::default(),
            messages_count: 0,
            context: PartitionContext::default(),
            members: Vec::new(),
            in_sync_members: Vec::new(),
        }
    }

    fn offset(current_offset: u64, stored_offset: u64) -> ConsumerOffsetInfo {
        ConsumerOffsetInfo {
            partition_id: 0,
            current_offset,
            stored_offset,
        }
    }

    fn joined(row: &[String]) -> String {
        row.join(" | ")
    }

    #[test]
    fn should_print_dashes_when_no_offset_is_stored() {
        let owners = HashMap::new();
        let (rows, error) = partition_rows(vec![partition(0)], &owners, vec![Ok(None)]);
        assert!(error.is_none());
        assert_eq!(rows.len(), 1);
        assert_eq!(
            joined(&rows[0]),
            format!("0 | {ABSENT_CELL} | {ABSENT_CELL} | {ABSENT_CELL} | {ABSENT_CELL}")
        );
    }

    #[test]
    fn should_report_zero_lag_when_stored_offset_leads_current() {
        let owners = HashMap::new();
        let (rows, error) =
            partition_rows(vec![partition(0)], &owners, vec![Ok(Some(offset(4, 10)))]);
        assert!(error.is_none());
        assert_eq!(joined(&rows[0]), "0 | - | 4 | 10 | 0");
    }

    #[test]
    fn should_subtract_the_stored_offset_from_the_offset_reply() {
        let owners = HashMap::new();
        let (rows, error) =
            partition_rows(vec![partition(0)], &owners, vec![Ok(Some(offset(20, 5)))]);
        assert!(error.is_none());
        assert_eq!(joined(&rows[0]), "0 | - | 20 | 5 | 15");
    }

    #[test]
    fn should_keep_the_other_partition_when_one_offset_read_fails() {
        let owners = HashMap::from([(0, 17), (1, 17)]);
        let (rows, error) = partition_rows(
            vec![partition(0), partition(1)],
            &owners,
            vec![
                Ok(Some(offset(20, 5))),
                Err(anyhow::anyhow!("offset failed")),
            ],
        );
        let error = error.expect("the failed offset read is returned");
        assert!(error.to_string().contains("offset failed"), "{error}");
        assert_eq!(joined(&rows[0]), "0 | 17 | 20 | 5 | 15");
        assert_eq!(
            joined(&rows[1]),
            format!("1 | 17 | {ERROR_CELL} | {ERROR_CELL} | {ERROR_CELL}")
        );
    }

    #[test]
    fn should_sort_partition_ids_without_inventing_a_zero_row() {
        let owners = HashMap::from([(3, 17), (4, 17)]);
        let (rows, error) = partition_rows(
            vec![partition(4), partition(3)],
            &owners,
            vec![Ok(Some(offset(20, 5))), Ok(Some(offset(8, 2)))],
        );
        assert!(error.is_none());
        assert_eq!(
            rows.iter().map(|row| joined(row)).collect::<Vec<_>>(),
            vec![
                "3 | 17 | 8 | 2 | 6".to_string(),
                "4 | 17 | 20 | 5 | 15".to_string(),
            ]
        );
    }
}
