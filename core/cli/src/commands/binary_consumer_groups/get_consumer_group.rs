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

use anyhow::Context;
use async_trait::async_trait;
use comfy_table::{Table, presets::ASCII_NO_BORDERS};
use futures_util::stream::{self, StreamExt};
use iggy_common::{
    BINARY_OPERATION_TIMEOUT, Client, Consumer, ConsumerGroupDetails, ConsumerOffsetInfo,
    Identifier, IggyError, Page, PageQuery, Partition,
};
use tokio::time::{Instant, timeout_at};
use tracing::{Level, event};

use crate::commands::cli_command::{CliCommand, PRINT_TARGET};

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

        log_consumer_group(&consumer_group);

        // These reads are not atomic. Use the returned group id so a reused
        // group name cannot redirect the offset reads.
        let consumer = Consumer::group(Identifier::numeric(consumer_group.id)?);
        let (stream_id, topic_id) = (&self.stream_id, &self.topic_id);
        let deadline = Instant::now() + BINARY_OPERATION_TIMEOUT;
        let pages = PageQuery::whole_list().read_to_end(|query| async move {
            let page = client
                .get_partitions_page(stream_id, topic_id, &query)
                .await?;
            Ok(Page {
                items: page.items.into_iter().map(PartitionRow::from).collect(),
                next: page.next,
            })
        });
        let mut rows = timeout_at(deadline, pages)
            .await
            .unwrap_or(Err(IggyError::TaskTimeout))
            .with_context(|| {
                format!("Problem getting partitions for stream with ID: {stream_id} and topic with ID: {topic_id}")
            })?;
        let first_error = read_offsets(&mut rows, deadline, |id| {
            client.get_consumer_offset(&consumer, stream_id, topic_id, Some(id))
        })
        .await;

        let owners: HashMap<u32, u32> = consumer_group
            .members
            .iter()
            .flat_map(|member| member.partitions.iter().map(|id| (*id, member.id)))
            .collect();
        let mut table = Table::new();
        let _: &mut Table = table.load_style(ASCII_NO_BORDERS).set_header([
            "Partition",
            "Member",
            "Current offset",
            "Stored offset",
            "Lag",
        ]);
        for row in rows {
            let _: &mut Table = table.add_row(row.cells(owners.get(&row.id).copied()));
        }
        event!(target: PRINT_TARGET, Level::INFO, "{table}");

        if let Some((id, error)) = first_error {
            return Err(error).with_context(|| {
                format!(
                    "Problem getting consumer offset for consumer group with ID: {} for stream with ID: {stream_id} and topic with ID: {topic_id} and partition with ID: {id}",
                    self.group_id
                )
            });
        }
        Ok(())
    }
}

fn log_consumer_group(consumer_group: &ConsumerGroupDetails) {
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
        for member in &consumer_group.members {
            let _: &mut Table = members_table.add_row(vec![
                format!("{}", member.id).as_str(),
                format!("{}", member.partitions_count).as_str(),
                member
                    .partitions
                    .iter()
                    .map(u32::to_string)
                    .collect::<Vec<String>>()
                    .join(", ")
                    .as_str(),
            ]);
        }
        let _: &mut Table = table.add_row(vec!["Members", members_table.to_string().as_str()]);
    }

    event!(target: PRINT_TARGET, Level::INFO, "{table}");
}

struct PartitionRow {
    id: u32,
    offsets: Offsets,
}

enum Offsets {
    Unstored {
        current_offset: u64,
        messages_count: u64,
    },
    Stored(ConsumerOffsetInfo),
    Failed,
}

impl From<Partition> for PartitionRow {
    fn from(partition: Partition) -> Self {
        Self {
            id: partition.id,
            offsets: Offsets::Unstored {
                current_offset: partition.current_offset,
                messages_count: partition.messages_count,
            },
        }
    }
}

impl PartitionRow {
    fn cells(&self, owner: Option<u32>) -> [String; 5] {
        let member = owner.map_or_else(|| ABSENT_CELL.to_owned(), |id| id.to_string());
        let (current, stored, lag) = match &self.offsets {
            Offsets::Unstored {
                current_offset,
                messages_count,
            } => (
                current_offset.to_string(),
                ABSENT_CELL.to_owned(),
                messages_count.to_string(),
            ),
            Offsets::Stored(info) => (
                info.current_offset.to_string(),
                info.stored_offset.to_string(),
                // Recovery can leave the stored offset ahead of the log.
                info.current_offset
                    .saturating_sub(info.stored_offset)
                    .to_string(),
            ),
            Offsets::Failed => (
                ERROR_CELL.to_owned(),
                ERROR_CELL.to_owned(),
                ERROR_CELL.to_owned(),
            ),
        };
        [self.id.to_string(), member, current, stored, lag]
    }
}

async fn read_offsets<Fut>(
    rows: &mut [PartitionRow],
    deadline: Instant,
    read: impl Fn(u32) -> Fut + Sync,
) -> Option<(u32, IggyError)>
where
    Fut: Future<Output = Result<Option<ConsumerOffsetInfo>, IggyError>> + Send,
{
    // Pages arrive in id order. Updating each row in place keeps that order
    // while a slow partition occupies only its own slot.
    let read = &read;
    let mut replies = stream::iter(rows.iter_mut())
        .map(|row| async move {
            // timeout_at polls the future once even if the deadline has passed.
            let reply = if Instant::now() >= deadline {
                Err(IggyError::TaskTimeout)
            } else {
                timeout_at(deadline, read(row.id))
                    .await
                    .unwrap_or(Err(IggyError::TaskTimeout))
            };
            (row, reply)
        })
        .buffer_unordered(OFFSET_READ_CONCURRENCY)
        // Erase the row borrow so async_trait can prove the command future is Send.
        .boxed();
    let mut first_error = None;
    while let Some((row, reply)) = replies.next().await {
        match reply {
            Ok(Some(info)) => row.offsets = Offsets::Stored(info),
            Ok(None) => {}
            Err(error) => {
                row.offsets = Offsets::Failed;
                if first_error.is_none() {
                    first_error = Some((row.id, error));
                }
            }
        }
    }
    first_error
}

#[cfg(test)]
mod tests {
    use std::future::ready;
    use std::time::Duration;

    use tokio::sync::Notify;

    use super::*;

    const TEST_TIMEOUT: Duration = Duration::from_secs(2);

    const fn row(id: u32) -> PartitionRow {
        PartitionRow {
            id,
            offsets: Offsets::Unstored {
                current_offset: 9,
                messages_count: 10,
            },
        }
    }

    #[tokio::test]
    async fn should_use_the_message_count_without_a_stored_offset() {
        let mut rows = [row(3)];
        let error = read_offsets(&mut rows, Instant::now() + TEST_TIMEOUT, |_| {
            ready(Ok(None))
        })
        .await;
        assert!(error.is_none(), "{error:?}");
        assert_eq!(rows[0].cells(None).join(" | "), "3 | - | 9 | - | 10");
    }

    #[tokio::test]
    async fn should_keep_successful_rows_and_report_only_the_first_error() {
        let mut rows = [row(3), row(4), row(5), row(6)];
        let error = read_offsets(&mut rows, Instant::now() + TEST_TIMEOUT, |id| {
            ready(match id {
                3 => Err(IggyError::Unauthorized),
                5 => Err(IggyError::InvalidIdentifier),
                _ => Ok(Some(ConsumerOffsetInfo {
                    partition_id: id,
                    current_offset: u64::from(id),
                    stored_offset: if id == 4 { 10 } else { 2 },
                })),
            })
        })
        .await;
        assert!(
            matches!(error, Some((3, IggyError::Unauthorized))),
            "{error:?}"
        );
        assert_eq!(
            rows[0].cells(Some(17)).join(" | "),
            "3 | 17 | error | error | error"
        );
        assert_eq!(rows[1].cells(None).join(" | "), "4 | - | 4 | 10 | 0");
        assert_eq!(
            rows[2].cells(None).join(" | "),
            "5 | - | error | error | error"
        );
        assert_eq!(rows[3].cells(Some(18)).join(" | "), "6 | 18 | 6 | 2 | 4");
    }

    #[tokio::test]
    async fn should_start_later_reads_while_the_first_partition_is_slow() {
        let last = u32::try_from(OFFSET_READ_CONCURRENCY).unwrap();
        let mut rows: Vec<_> = (0..=last).map(row).collect();
        let release = Notify::new();
        let error = read_offsets(&mut rows, Instant::now() + TEST_TIMEOUT, |id| {
            let release = &release;
            async move {
                if id == 0 {
                    release.notified().await;
                } else if id == last {
                    release.notify_one();
                }
                Ok(Some(ConsumerOffsetInfo {
                    partition_id: id,
                    current_offset: u64::from(id),
                    stored_offset: 0,
                }))
            }
        })
        .await;
        assert!(error.is_none(), "{error:?}");
        for (id, row) in (0..=last).zip(rows) {
            assert_eq!(
                row.cells(None).join(" | "),
                format!("{id} | - | {id} | 0 | {id}")
            );
        }
    }

    #[tokio::test]
    async fn should_mark_unstarted_rows_as_failed_without_sending_reads() {
        let mut rows = [row(3), row(4)];
        let error = read_offsets(&mut rows, Instant::now(), |_| async {
            panic!("a read started after the deadline");
        })
        .await;
        assert!(
            matches!(error, Some((3, IggyError::TaskTimeout))),
            "{error:?}"
        );
        for row in rows {
            assert!(matches!(row.offsets, Offsets::Failed));
        }
    }
}
