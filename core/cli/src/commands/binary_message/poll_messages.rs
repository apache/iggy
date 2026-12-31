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
use comfy_table::{Cell, CellAlignment, Row, Table};
use futures_util::StreamExt;
use iggy::clients::client::IggyClient;
use iggy::prelude::{IggyConsumer, ReadError, ReceivedMessage};
use iggy_binary_protocol::WireUserHeaders;
use iggy_binary_protocol::primitives::partition_history::PartitionContext;
use iggy_common::Client;
use iggy_common::{
    AutoCommit, CommitAfter, CommitPolicy, Consumer, HeaderKey, HeaderKind, Identifier,
    IggyByteSize, IggyDuration, IggyMessage, IggyTimestamp, NonZeroIggyDuration, PollOptions,
    PolledMessages, PollingKind, PollingStrategy, Sizeable,
    wire_conversions::user_headers_from_wire,
};
use std::collections::HashSet;
use std::io::Write;
use std::time::{Duration, Instant};
use tokio::fs::{File, OpenOptions};
use tokio::io::{AsyncWriteExt, BufWriter};
use tokio::time;
use tracing::{Level, event};

/// Idle time after which a group poll without `--follow` stops. A new group member can take
/// several seconds to receive its first message.
const GROUP_IDLE_WAIT: Duration = Duration::from_secs(5);
/// Lets the server hold an idle poll, so a new message shows without a client retry.
const POLL_WAIT: Duration = Duration::from_secs(1);
/// Stored with `--auto-commit` at this interval, and again on shutdown.
const GROUP_COMMIT_INTERVAL: Duration = Duration::from_secs(1);
const ROW_HEADER: &str = "Offset\tPartition\tTimestamp\tID\tLength\tPayload";

/// Polls messages from a partition or as a member of a consumer group, and
/// prints them or stores them in a file.
pub struct PollMessagesCmd {
    stream_id: Identifier,
    topic_id: Identifier,
    partition_id: Option<u32>,
    consumer: Consumer,
    strategy: PollingStrategy,
    options: PollOptions,
    show_headers: bool,
    output_file: Option<String>,
    consumer_group: Option<String>,
    follow: bool,
    auto_commit: bool,
}

impl PollMessagesCmd {
    /// Creates the command for topic `topic_id` of stream `stream_id`.
    ///
    /// `message_count` is the number of messages to poll; with `follow` the
    /// command keeps polling and uses the batch size of the SDK. `consumer` is
    /// the consumer id, and `consumer_group` names a group to join in place of
    /// one partition. `auto_commit` stores the offset of the messages it read.
    /// `output_file` takes the messages in place of stdout, and `show_headers`
    /// adds the user headers to the printed rows.
    #[expect(
        clippy::too_many_arguments,
        reason = "public constructor of the published library, and a params struct would change its signature"
    )]
    #[must_use]
    pub fn new(
        stream_id: Identifier,
        topic_id: Identifier,
        partition_id: Option<u32>,
        message_count: u32,
        auto_commit: bool,
        strategy: PollingStrategy,
        consumer: Identifier,
        show_headers: bool,
        output_file: Option<String>,
        consumer_group: Option<String>,
        follow: bool,
    ) -> Self {
        let commit = if auto_commit {
            CommitPolicy::OnRead
        } else {
            CommitPolicy::Manual
        };
        // Follow mode keeps the SDK batch size, so a backlog is not read one message per trip.
        let count = if follow {
            PollOptions::default().count
        } else {
            message_count
        };
        Self {
            stream_id,
            topic_id,
            partition_id,
            consumer: Consumer::new(consumer),
            strategy,
            options: PollOptions {
                count,
                commit,
                ..PollOptions::default()
            },
            show_headers,
            output_file,
            consumer_group,
            follow,
            auto_commit,
        }
    }

    fn build_consumer_group(
        &self,
        client: &IggyClient,
        group: &str,
    ) -> anyhow::Result<IggyConsumer> {
        // The builder takes names only; stream and topic are set after the placeholders.
        let consumer = client
            .consumer_group(group, group, group)
            .with_context(|| format!("Invalid consumer group name: {group}"))?
            .stream(self.stream_id.clone())
            .topic(self.topic_id.clone())
            .polling_strategy(self.strategy)
            .poll_options(PollOptions {
                count: self.options.count,
                max_wait: IggyDuration::new(POLL_WAIT),
                commit: self.group_commit_policy(),
                ..PollOptions::default()
            })
            .do_not_create_consumer_group_if_not_exists()
            .build();
        Ok(consumer)
    }

    /// A position is stored only for printed messages, so a run that is killed re-delivers
    /// messages instead of skipping them.
    fn group_commit_policy(&self) -> CommitPolicy {
        if !self.auto_commit {
            return CommitPolicy::Manual;
        }
        CommitPolicy::Auto(AutoCommit {
            interval: NonZeroIggyDuration::new(GROUP_COMMIT_INTERVAL).ok(),
            every: None,
            after: CommitAfter::Marked,
        })
    }

    #[expect(
        clippy::significant_drop_tightening,
        reason = "the output file and the consumer stay open until the group leave ends, and an earlier drop would reorder the file close and the leave"
    )]
    async fn poll_consumer_group(&self, client: &IggyClient, group: &str) -> anyhow::Result<()> {
        // Opened before the join, so a bad path costs no join and no rebalance.
        let mut output = match self.output_file.as_deref() {
            Some(path) => Some(OutputFile::open(path).await?),
            None => None,
        };
        let mut consumer = self.build_consumer_group(client, group)?;
        let polled = self
            .receive_group_messages(&mut consumer, group, output.as_mut())
            .await;
        // Ctrl-C during the leave exits at once. The first Ctrl-C replaced the default SIGINT
        // action, so without this a second one would do nothing.
        let stopped = tokio::select! {
            stopped = consumer.shutdown() => stopped,
            _ = tokio::signal::ctrl_c() => std::process::exit(130),
        };
        // The poll error is the one to report. A failed leave is only logged by the SDK.
        polled?;
        stopped.with_context(|| format!("Problem stopping consumer group: {group}"))
    }

    async fn receive_group_messages(
        &self,
        consumer: &mut IggyConsumer,
        group: &str,
        mut output: Option<&mut OutputFile<'_>>,
    ) -> anyhow::Result<()> {
        let interrupt = tokio::signal::ctrl_c();
        tokio::pin!(interrupt);
        tokio::select! {
            _ = &mut interrupt => return Ok(()),
            init = consumer.init() => init
                .with_context(|| format!("Problem joining consumer group: {group}"))?,
        }

        if output.is_none() {
            write_line(ROW_HEADER).context("Problem writing to standard output")?;
        }
        let idle = (!self.follow).then_some(GROUP_IDLE_WAIT);
        let start = Instant::now();
        let mut last_arrival = start;
        let mut polled_count = 0usize;
        let mut polled_size = IggyByteSize::default();
        while self.follow || polled_count < self.options.count as usize {
            // Rows already read reach the file before the wait, so a long idle keeps none back.
            if let Some(output) = output.as_mut() {
                output
                    .flush()
                    .await
                    .with_context(|| format!("Problem writing message to file: {}", output.path))?;
            }
            let next = tokio::select! {
                _ = &mut interrupt => break,
                next = Self::next_message(consumer, idle) => next,
            };
            let Some(received) = next else {
                break;
            };
            let received = match received {
                Ok(received) => received,
                Err(error) => {
                    if consumer.read_error_ends_consumption(&error).await {
                        return Err(error)
                            .with_context(|| format!("Problem polling consumer group: {group}"));
                    }
                    tracing::error!("Error while polling consumer group {group}: {error}");
                    continue;
                }
            };
            let partition_id = received.partition_id;
            let checkpoint = received.checkpoint();
            let message = received.message;
            if let Some(output) = output.as_mut() {
                let saved = output
                    .store(std::slice::from_ref(&message))
                    .await
                    .with_context(|| format!("Problem writing message to file: {}", output.path))?;
                polled_size += saved;
            } else {
                write_line(&row(self.show_headers, partition_id, &message))
                    .context("Problem writing to standard output")?;
                polled_size += message.get_size_bytes();
            }
            if self.auto_commit {
                consumer
                    .mark(checkpoint)
                    .context("Problem marking polled message")?;
            }
            polled_count += 1;
            last_arrival = Instant::now();
        }

        if let Some(output) = output.as_mut() {
            output
                .flush()
                .await
                .with_context(|| format!("Problem writing message to file: {}", output.path))?;
        }
        if !self.follow {
            log_polled(
                polled_count,
                polled_size,
                IggyDuration::new(last_arrival.duration_since(start)),
            );
        }
        Ok(())
    }

    async fn next_message(
        consumer: &mut IggyConsumer,
        idle: Option<Duration>,
    ) -> Option<Result<ReceivedMessage, ReadError>> {
        match idle {
            None => consumer.next().await,
            Some(idle) => time::timeout(idle, consumer.next()).await.ok().flatten(),
        }
    }

    async fn flush_partition_batch(
        output: Option<&mut OutputFile<'_>>,
        batch: &PolledMessages,
        show_headers: bool,
    ) -> anyhow::Result<()> {
        if batch.messages.is_empty() {
            return Ok(());
        }
        if let Some(file) = output {
            let _saved = file
                .store(&batch.messages)
                .await
                .with_context(|| format!("Problem writing message to file: {}", file.path))?;
            file.flush()
                .await
                .with_context(|| format!("Problem writing message to file: {}", file.path))?;
        } else {
            let mut stdout = BufWriter::new(tokio::io::stdout());
            for message in &batch.messages {
                let mut line = row(show_headers, batch.partition_id, message);
                line.push('\n');
                stdout
                    .write_all(line.as_bytes())
                    .await
                    .context("Problem writing to standard output")?;
            }
            stdout
                .flush()
                .await
                .context("Problem flushing standard output")?;
        }
        Ok(())
    }

    async fn follow_partition<Fut: Future<Output = anyhow::Result<PolledMessages>>>(
        &self,
        mut output: Option<OutputFile<'_>>,
        stored_offset: impl Future<Output = anyhow::Result<Option<u64>>>,
        mut poll: impl FnMut(PollingStrategy, PollOptions) -> Fut,
        interrupt: impl Future<Output = std::io::Result<()>>,
    ) -> anyhow::Result<()> {
        let options = PollOptions {
            max_wait: IggyDuration::new(POLL_WAIT),
            ..self.options
        };
        let finish_on_interrupt = !matches!(options.commit, CommitPolicy::Manual);
        tokio::pin!(interrupt);
        let mut strategy = self.strategy;
        if strategy.kind == PollingKind::Next {
            // The offset lookup carries no partition history. Pin it before the lookup
            // so a recreated topic cannot accept an offset from the previous one.
            let probe = PollOptions {
                count: 1,
                ..PollOptions::default()
            };
            let batch = tokio::select! {
                biased;
                result = &mut interrupt => return result.context("Problem waiting for Ctrl-C"),
                result = poll(PollingStrategy::last(), probe) => result?,
            };
            let context = batch.context();
            if context == PartitionContext::default() {
                return Err(iggy_common::IggyError::HistoryUnavailable.into());
            }
            let stored = tokio::select! {
                biased;
                result = &mut interrupt => return result.context("Problem waiting for Ctrl-C"),
                result = stored_offset => result?,
            };
            strategy = PollingStrategy::continuation(
                batch.partition_id,
                PollingKind::Offset,
                stored.map_or(0, |offset| offset.saturating_add(1)),
                context,
            );
        }
        if output.is_none() {
            let mut stdout = tokio::io::stdout();
            stdout
                .write_all(format!("{ROW_HEADER}\n").as_bytes())
                .await?;
            stdout.flush().await?;
        }
        loop {
            if finish_on_interrupt {
                tokio::select! {
                    biased;
                    result = &mut interrupt => return result.context("Problem waiting for Ctrl-C"),
                    () = std::future::ready(()) => {}
                }
            }
            // Resolve Last once, before a deferred poll can move the tail.
            let request = if strategy.kind == PollingKind::Last {
                PollOptions {
                    count: 1,
                    max_wait: Duration::ZERO.into(),
                    ..options
                }
            } else {
                options
            };
            let poll_fut = poll(strategy, request);
            tokio::pin!(poll_fut);
            let batch = tokio::select! {
                result = &mut interrupt => {
                    if finish_on_interrupt {
                        let batch = poll_fut.await?;
                        Self::flush_partition_batch(output.as_mut(), &batch, self.show_headers)
                            .await?;
                    }
                    return result.context("Problem waiting for Ctrl-C");
                }
                result = &mut poll_fut => result?,
            };
            strategy = batch.continuation();
            // An empty served Last starts at zero. A zero context means the
            // partition could not serve the probe, so retry Last instead.
            if strategy.kind == PollingKind::Last && batch.context() != PartitionContext::default()
            {
                strategy = PollingStrategy::continuation(
                    batch.partition_id,
                    PollingKind::Offset,
                    0,
                    batch.context(),
                );
            }
            Self::flush_partition_batch(output.as_mut(), &batch, self.show_headers).await?;
        }
    }

    async fn print_batch(
        &self,
        messages: &[IggyMessage],
        elapsed: IggyDuration,
        output: Option<&mut OutputFile<'_>>,
    ) -> anyhow::Result<(), anyhow::Error> {
        let polled_size = IggyByteSize::from(
            messages
                .iter()
                .map(|m| m.get_size_bytes().as_bytes_u64())
                .sum::<u64>(),
        );

        log_polled(messages.len(), polled_size, elapsed);

        if let Some(output) = output {
            let output_file = output.path;
            event!(target: PRINT_TARGET, Level::INFO, "Storing messages to {output_file} binary file");

            let saved_size = output
                .store(messages)
                .await
                .with_context(|| format!("Problem writing message to file: {output_file}"))?;
            output
                .flush()
                .await
                .with_context(|| format!("Problem writing message to file: {output_file}"))?;

            let saved_size_str = saved_size.as_human_string();
            let message_count_message = messages_label(messages.len());
            event!(target: PRINT_TARGET, Level::INFO, "Stored {message_count_message} of total size {saved_size_str} to {output_file} binary file");
        } else {
            let message_header_keys = self.create_message_header_keys(messages);

            let mut table = Table::new();
            let table_header = Self::create_table_header(&message_header_keys);
            let table_content = Self::create_table_content(messages, &message_header_keys);
            let _: &mut Table = table.set_header(table_header).add_rows(table_content);

            event!(target: PRINT_TARGET, Level::INFO, "{table}");
        }

        Ok(())
    }

    fn create_message_header_keys(
        &self,
        polled_messages: &[IggyMessage],
    ) -> HashSet<(HeaderKey, HeaderKind)> {
        if !self.show_headers {
            return HashSet::new();
        }

        polled_messages
            .iter()
            .flat_map(|m| {
                m.user_headers
                    .as_ref()
                    .map_or_else(Vec::new, |user_headers| match WireUserHeaders::from_bytes(
                        user_headers.clone(),
                    )
                    .map_err(|_| iggy_common::IggyError::InvalidHeaderKey)
                    .and_then(|w| user_headers_from_wire(&w))
                    {
                        Ok(headers) => headers
                            .iter()
                            .map(|(k, v)| (k.clone(), v.kind()))
                            .collect::<Vec<_>>(),
                        Err(e) => {
                            tracing::error!("Failed to parse user headers, error: {e}");
                            vec![]
                        }
                    })
            })
            .collect::<HashSet<_>>()
    }

    fn create_table_header(header_key_set: &HashSet<(HeaderKey, HeaderKind)>) -> Row {
        let mut table_header = vec![
            Cell::new("Offset"),
            Cell::new("Timestamp"),
            Cell::new("ID"),
            Cell::new("Length"),
            Cell::new("Payload"),
        ];
        let message_headers = header_key_set
            .iter()
            .map(|(key, kind)| {
                Cell::new(format!("Header: {}\n{}", key.to_string_value(), kind))
                    .set_alignment(CellAlignment::Center)
            })
            .collect::<Vec<_>>();
        table_header.extend(message_headers);
        Row::from(table_header)
    }

    fn create_table_content(
        polled_messages: &[IggyMessage],
        message_header_keys: &HashSet<(HeaderKey, HeaderKind)>,
    ) -> Vec<Row> {
        polled_messages
            .iter()
            .map(|message| {
                let mut row = vec![
                    format!("{}", message.header.offset),
                    IggyTimestamp::from(message.header.timestamp)
                        .to_local_string("%Y-%m-%d %H:%M:%S%.6f"),
                    format!("{}", message.header.id),
                    format!("{}", message.payload.len()),
                    String::from_utf8_lossy(&message.payload).to_string(),
                ];

                let values = message_header_keys
                    .iter()
                    .map(|(key, kind)| {
                        message
                            .user_headers_map()
                            .ok()
                            .flatten()
                            .as_ref()
                            .map(|h| {
                                h.get(key)
                                    .filter(|v| v.kind() == *kind)
                                    .map(iggy_common::HeaderField::to_string_value)
                                    .unwrap_or_default()
                            })
                            .unwrap_or_default()
                    })
                    .collect::<Vec<_>>();
                row.extend(values);
                Row::from(row)
            })
            .collect::<_>()
    }
}

#[async_trait]
impl CliCommand for PollMessagesCmd {
    fn explain(&self) -> String {
        format!(
            "poll messages from topic ID: {} and stream with ID: {}",
            self.topic_id, self.stream_id
        )
    }

    /// Follow mode prints only rows on stdout, so the banner goes to stderr.
    fn stdout_is_data(&self) -> bool {
        self.follow
    }

    async fn execute_cmd(&mut self, client: &dyn Client) -> anyhow::Result<(), anyhow::Error> {
        let partition_id = self
            .partition_id
            .context("Partition ID is required without --consumer-group")?;
        // Before the first poll, so a file that does not open fails the command before
        // `--auto-commit` stores an offset.
        let mut output = match self.output_file.as_deref() {
            Some(path) => Some(OutputFile::open(path).await?),
            None => None,
        };
        let stream = &self.stream_id;
        let topic = &self.topic_id;
        let consumer = &self.consumer;
        let poll = |strategy, options| async move {
            client
                .poll_messages(stream, topic, partition_id, consumer, &strategy, options)
                .await
                .with_context(|| {
                    format!("Problem polling messages to topic with ID: {topic} and stream with ID: {stream}")
                })
        };
        if self.follow {
            let stored_offset = async {
                let stored = client
                    .get_consumer_offset(consumer, stream, topic, Some(partition_id))
                    .await
                    .context("Problem reading the consumer offset")?;
                Ok(stored.map(|info| info.stored_offset))
            };
            let stop = tokio::sync::Notify::new();
            let signals = async {
                tokio::signal::ctrl_c().await?;
                stop.notify_one();
                // A full pipe can keep the final flush pending indefinitely.
                tokio::signal::ctrl_c().await?;
                std::process::exit(130)
            };
            return tokio::select! {
                biased;
                result = signals => result,
                result = self.follow_partition(output, stored_offset, poll, async {
                    stop.notified().await;
                    Ok(())
                }) => result,
            };
        }
        let mut strategy = self.strategy;
        let mut polled_count = 0;
        // One reply holds at most `max_bytes`, so the command reads on until it has
        // `--message-count` messages or gets an empty batch.
        while polled_count < self.options.count {
            let start = std::time::Instant::now();
            let polled_messages = poll(
                strategy,
                PollOptions {
                    count: self.options.count - polled_count,
                    ..self.options
                },
            )
            .await?;
            let elapsed = IggyDuration::new(start.elapsed());

            // An empty first batch is still printed, so the operator sees that nothing matched.
            if polled_count == 0 {
                event!(target: PRINT_TARGET, Level::INFO,
                    "Polled messages from topic with ID: {} and stream with ID: {} (from partition with ID: {})",
                    self.topic_id,
                    self.stream_id,
                    polled_messages.partition_id,
                );
            } else if polled_messages.messages.is_empty() {
                break;
            }
            self.print_batch(&polled_messages.messages, elapsed, output.as_mut())
                .await?;
            if polled_messages.messages.is_empty() {
                break;
            }
            #[expect(
                clippy::cast_possible_truncation,
                reason = "the poll asks for at most the u32 count that is left, and the server returns no more than it asks for"
            )]
            let batch_count = polled_messages.messages.len() as u32;
            polled_count += batch_count;
            strategy = polled_messages.continuation();
        }

        Ok(())
    }

    async fn execute_with_iggy_client(&mut self, client: &IggyClient) -> anyhow::Result<()> {
        match self.consumer_group.clone() {
            Some(group) => self.poll_consumer_group(client, &group).await,
            None => self.execute_cmd(client).await,
        }
    }
}

fn messages_label(count: usize) -> String {
    match count {
        1 => "1 message".into(),
        count => format!("{count} messages"),
    }
}

fn log_polled(count: usize, size: IggyByteSize, elapsed: IggyDuration) {
    let message_count_message = messages_label(count);
    event!(target: PRINT_TARGET, Level::INFO, "Polled {message_count_message} of total size {size}, it took {}", elapsed.as_human_time_string());
}

/// One message as a tab-separated row. Fields are escaped so a tab or newline in a payload
/// cannot split the row.
fn row(show_headers: bool, partition_id: u32, message: &IggyMessage) -> String {
    let mut fields = vec![
        message.header.offset.to_string(),
        partition_id.to_string(),
        IggyTimestamp::from(message.header.timestamp).to_local_string("%Y-%m-%d %H:%M:%S%.6f"),
        message.header.id.to_string(),
        message.payload.len().to_string(),
        String::from_utf8_lossy(&message.payload).into_owned(),
    ];
    if show_headers {
        match message.user_headers_map() {
            Ok(Some(headers)) => fields.extend(headers.iter().map(|(key, value)| {
                format!("{}={}", key.to_string_value(), value.to_string_value())
            })),
            Ok(None) => {}
            Err(error) => tracing::error!("Failed to parse user headers, error: {error}"),
        }
    }
    fields
        .iter()
        .map(|field| escape(field))
        .collect::<Vec<_>>()
        .join("\t")
}

fn escape(field: &str) -> String {
    field
        .replace('\\', "\\\\")
        .replace('\t', "\\t")
        .replace('\n', "\\n")
        .replace('\r', "\\r")
}

fn write_line(line: &str) -> std::io::Result<()> {
    let mut stdout = std::io::stdout().lock();
    writeln!(stdout, "{line}")?;
    stdout.flush()
}

/// The `--output-file`, open for the whole command.
struct OutputFile<'a> {
    path: &'a str,
    writer: BufWriter<File>,
}

impl<'a> OutputFile<'a> {
    async fn open(path: &'a str) -> anyhow::Result<Self> {
        let file = OpenOptions::new()
            .append(true)
            .create(true)
            .open(path)
            .await
            .with_context(|| format!("Problem opening file for writing: {path}"))?;
        Ok(Self {
            path,
            writer: BufWriter::new(file),
        })
    }

    /// Buffers `messages`. A failed write surfaces at the next [`Self::flush`].
    async fn store(&mut self, messages: &[IggyMessage]) -> std::io::Result<IggyByteSize> {
        let mut saved_size = IggyByteSize::default();
        for message in messages {
            let message = message.to_bytes();
            saved_size += IggyByteSize::from(message.len() as u64);
            self.writer.write_all(&message).await?;
        }
        Ok(saved_size)
    }

    async fn flush(&mut self) -> std::io::Result<()> {
        self.writer.flush().await
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "test code stops at the first broken assumption"
)]
mod tests {
    use super::*;

    fn batch(payloads: &[&'static str]) -> Vec<IggyMessage> {
        payloads
            .iter()
            .map(|payload| IggyMessage::from(*payload))
            .collect()
    }

    fn stored_bytes(batches: &[&[IggyMessage]]) -> Vec<u8> {
        batches
            .iter()
            .flat_map(|batch| batch.iter())
            .flat_map(iggy_common::IggyMessage::to_bytes)
            .collect()
    }

    #[tokio::test]
    async fn follow_partition_resumes_without_committing() {
        check_partition_follow(false, CommitPolicy::Manual, PollingStrategy::first()).await;
    }

    #[tokio::test]
    async fn follow_partition_commits_on_read_when_requested() {
        check_partition_follow(true, CommitPolicy::OnRead, PollingStrategy::first()).await;
    }

    #[tokio::test]
    async fn given_next_when_idle_should_keep_the_initial_offset() {
        check_partition_follow(false, CommitPolicy::Manual, PollingStrategy::next()).await;
    }

    fn next_follower() -> PollMessagesCmd {
        let id = Identifier::numeric(1).unwrap();
        PollMessagesCmd::new(
            id.clone(),
            id.clone(),
            Some(1),
            1,
            true,
            PollingStrategy::next(),
            id,
            false,
            None,
            None,
            true,
        )
    }

    #[tokio::test]
    async fn given_next_when_topic_is_recreated_should_poll_with_the_original_context() {
        let context = PartitionContext {
            incarnation: 3,
            owner_generation: 9,
            metadata_op: 12,
        };
        let probed = std::cell::Cell::new(false);
        let lookup = async {
            assert!(probed.get());
            Ok(Some(9))
        };
        let poll = |strategy: PollingStrategy, options: PollOptions| {
            if !probed.replace(true) {
                assert_eq!(options.commit, CommitPolicy::Manual);
                assert_eq!(options.count, 1);
                assert_eq!(options.max_wait.get_duration(), Duration::ZERO);
                return std::future::ready(Ok(PolledMessages::new(context, 1, 9, 0, vec![])));
            }
            assert_eq!(strategy.kind, PollingKind::Offset);
            assert_eq!(strategy.value, 10);
            assert_eq!(strategy.context(), Some(context));
            assert_eq!(strategy.partition_id(), Some(1));
            assert_eq!(options.commit, CommitPolicy::OnRead);
            std::future::ready(Err(iggy_common::IggyError::HistoryUnavailable.into()))
        };
        let error = next_follower()
            .follow_partition(None, lookup, poll, std::future::pending())
            .await
            .unwrap_err();
        assert!(matches!(
            error.downcast_ref(),
            Some(iggy_common::IggyError::HistoryUnavailable)
        ));
    }

    #[tokio::test]
    async fn given_next_when_probe_has_no_context_should_stop_before_lookup() {
        let poll = |_: PollingStrategy, options: PollOptions| {
            assert_eq!(options.commit, CommitPolicy::Manual);
            std::future::ready(Ok(PolledMessages::new(
                PartitionContext::default(),
                1,
                0,
                0,
                vec![],
            )))
        };
        let error = next_follower()
            .follow_partition(
                None,
                async { panic!("unexpected offset lookup") },
                poll,
                std::future::pending(),
            )
            .await
            .unwrap_err();
        assert!(matches!(
            error.downcast_ref(),
            Some(iggy_common::IggyError::HistoryUnavailable)
        ));
    }

    #[tokio::test]
    async fn given_pending_offset_lookup_when_interrupted_should_stop_without_committing() {
        let started = tokio::sync::Notify::new();
        let lookup = async {
            started.notify_one();
            std::future::pending().await
        };
        let poll = |_: PollingStrategy, options: PollOptions| {
            assert_eq!(options.commit, CommitPolicy::Manual);
            let context = PartitionContext {
                incarnation: 1,
                owner_generation: 1,
                metadata_op: 1,
            };
            std::future::ready(Ok(PolledMessages::new(context, 1, 0, 0, vec![])))
        };
        let cmd = next_follower();
        let follow = cmd.follow_partition(None, lookup, poll, async {
            started.notified().await;
            Ok(())
        });
        time::timeout(Duration::from_secs(1), follow)
            .await
            .expect("Ctrl-C did not cancel the offset lookup")
            .unwrap();
    }

    async fn check_partition_follow(
        auto_commit: bool,
        expected_commit: CommitPolicy,
        initial_strategy: PollingStrategy,
    ) {
        use iggy_common::PollingKind::{First, Offset};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("follow.bin");
        let output = OutputFile::open(path.to_str().unwrap()).await.unwrap();
        let id = Identifier::numeric(1).unwrap();
        let cmd = PollMessagesCmd::new(
            id.clone(),
            id.clone(),
            Some(1),
            1,
            auto_commit,
            initial_strategy,
            id,
            false,
            None,
            None,
            true,
        );
        let mut first = batch(&["one", "two"]);
        let (initial, start) = if initial_strategy.kind == PollingKind::Next {
            ((Offset, 10), 10)
        } else {
            ((First, 0), 0)
        };
        first[0].header.offset = start;
        first[1].header.offset = start + 1;
        let mut second = batch(&["three"]);
        second[0].header.offset = start + 2;
        let expected = stored_bytes(&[&first, &second]);
        let mut replies = [vec![], first, vec![], second].into_iter();
        let mut starts = Vec::new();
        let stop = tokio::sync::Notify::new();
        let poll = |strategy: PollingStrategy, options: PollOptions| {
            assert_eq!(options.commit, expected_commit);
            let messages = if strategy.kind == PollingKind::Last {
                assert_eq!(initial_strategy.kind, PollingKind::Next);
                Some(batch(&["probe"]))
            } else {
                assert!(options.max_wait.get_duration() > Duration::ZERO);
                starts.push((strategy.kind, strategy.value));
                replies.next()
            };
            let stop = &stop;
            async move {
                let context = PartitionContext {
                    incarnation: 1,
                    owner_generation: 1,
                    metadata_op: 1,
                };
                let Some(messages) = messages else {
                    stop.notify_one();
                    if auto_commit {
                        tokio::task::yield_now().await;
                        let mut reply = PolledMessages::new(context, 1, start + 2, 0, Vec::new());
                        reply.set_request_start(&strategy);
                        return Ok(reply);
                    }
                    return std::future::pending().await;
                };
                let count = u32::try_from(messages.len()).unwrap();
                let mut reply = PolledMessages::new(context, 1, start + 2, count, messages);
                reply.set_request_start(&strategy);
                Ok(reply)
            }
        };
        let follow = cmd.follow_partition(Some(output), async { Ok(Some(9)) }, poll, async {
            stop.notified().await;
            Ok(())
        });
        time::timeout(Duration::from_secs(5), follow)
            .await
            .expect("follow did not stop while waiting for messages")
            .unwrap();

        assert_eq!(
            starts,
            [
                initial,
                (Offset, start),
                (Offset, start + 2),
                (Offset, start + 2),
                (Offset, start + 3)
            ]
        );
        assert_eq!(tokio::fs::read(path).await.unwrap(), expected);
    }

    #[tokio::test]
    async fn given_last_when_following_should_probe_once_then_resume_by_offset() {
        let id = Identifier::numeric(1).unwrap();
        let cmd = PollMessagesCmd::new(
            id.clone(),
            id.clone(),
            Some(1),
            1,
            true,
            PollingStrategy::last(),
            id,
            false,
            None,
            None,
            true,
        );
        let context = PartitionContext {
            incarnation: 1,
            owner_generation: 1,
            metadata_op: 1,
        };
        let mut tail = batch(&["tail"]);
        tail[0].header.offset = 9;
        for (probe, next) in [(vec![], 0), (tail, 10)] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("last.bin");
            let output = OutputFile::open(path.to_str().unwrap()).await.unwrap();
            let mut replies = [
                (PartitionContext::default(), vec![]),
                (context, probe),
                (context, vec![]),
            ]
            .into_iter();
            let stop = tokio::sync::Notify::new();
            let poll = |strategy: PollingStrategy, options: PollOptions| {
                assert_eq!(options.commit, CommitPolicy::OnRead);
                let (history, messages) = replies.next().unwrap();
                if replies.len() > 0 {
                    assert_eq!(strategy.kind, PollingKind::Last);
                    assert_eq!(options.count, 1);
                    assert_eq!(options.max_wait.get_duration(), Duration::ZERO);
                } else {
                    assert_eq!(strategy.kind, PollingKind::Offset);
                    assert_eq!(strategy.value, next);
                    assert_eq!(strategy.context(), Some(context));
                    assert_eq!(options.count, PollOptions::default().count);
                    assert_eq!(options.max_wait.get_duration(), POLL_WAIT);
                    stop.notify_one();
                }
                let count = u32::try_from(messages.len()).unwrap();
                let mut reply = PolledMessages::new(history, 1, 9, count, messages);
                reply.set_request_start(&strategy);
                std::future::ready(Ok(reply))
            };
            cmd.follow_partition(Some(output), std::future::pending(), poll, async {
                stop.notified().await;
                Ok(())
            })
            .await
            .unwrap();
        }
    }

    #[tokio::test]
    async fn follow_partition_finishes_committing_poll_and_flushes_on_interrupt() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("follow-commit-interrupt.bin");
        let output = OutputFile::open(path.to_str().unwrap()).await.unwrap();
        let id = Identifier::numeric(1).unwrap();
        let cmd = PollMessagesCmd::new(
            id.clone(),
            id.clone(),
            Some(1),
            1,
            true,
            PollingStrategy::first(),
            id,
            false,
            None,
            None,
            true,
        );
        let in_flight = batch(&["committed-in-flight"]);
        let expected = stored_bytes(&[&in_flight]);
        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        let mut release_rx = Some(release_rx);
        let mut in_flight_batch = Some(in_flight);
        let poll_started = tokio::sync::Notify::new();
        let stop = tokio::sync::Notify::new();
        let mut calls = 0usize;

        let poll = |strategy: PollingStrategy, options: PollOptions| {
            assert_eq!(options.commit, CommitPolicy::OnRead);
            calls += 1;
            let release = release_rx.take();
            let messages = in_flight_batch.take();
            let poll_started = &poll_started;
            async move {
                poll_started.notify_one();
                let (Some(release), Some(messages)) = (release, messages) else {
                    return std::future::pending().await;
                };
                release.await.unwrap();
                let count = u32::try_from(messages.len()).unwrap();
                let context = PartitionContext {
                    incarnation: 1,
                    owner_generation: 1,
                    metadata_op: 1,
                };
                let mut reply = PolledMessages::new(context, 1, 1, count, messages);
                reply.set_request_start(&strategy);
                Ok(reply)
            }
        };

        let follow = cmd.follow_partition(Some(output), std::future::pending(), poll, async {
            stop.notified().await;
            Ok(())
        });
        let driver = async {
            poll_started.notified().await;
            stop.notify_one();
            tokio::task::yield_now().await;
            release_tx.send(()).unwrap();
        };

        let (follow_result, ()) = time::timeout(Duration::from_secs(5), async {
            tokio::join!(follow, driver)
        })
        .await
        .expect("follow did not finish in-flight committing poll on interrupt");
        follow_result.unwrap();

        assert_eq!(calls, 1);
        assert_eq!(tokio::fs::read(path).await.unwrap(), expected);
    }

    #[tokio::test]
    async fn follow_partition_cancels_manual_poll_immediately_on_interrupt() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("follow-manual-interrupt.bin");
        let output = OutputFile::open(path.to_str().unwrap()).await.unwrap();
        let id = Identifier::numeric(1).unwrap();
        let cmd = PollMessagesCmd::new(
            id.clone(),
            id.clone(),
            Some(1),
            1,
            false,
            PollingStrategy::first(),
            id,
            false,
            None,
            None,
            true,
        );
        let poll_started = tokio::sync::Notify::new();
        let stop = tokio::sync::Notify::new();
        let mut calls = 0usize;

        let poll = |_strategy: PollingStrategy, options: PollOptions| {
            assert_eq!(options.commit, CommitPolicy::Manual);
            calls += 1;
            let poll_started = &poll_started;
            async move {
                poll_started.notify_one();
                std::future::pending().await
            }
        };

        let follow = cmd.follow_partition(Some(output), std::future::pending(), poll, async {
            stop.notified().await;
            Ok(())
        });
        let driver = async {
            poll_started.notified().await;
            stop.notify_one();
        };

        let (follow_result, ()) = time::timeout(Duration::from_secs(5), async {
            tokio::join!(follow, driver)
        })
        .await
        .expect("manual follow did not cancel immediately on interrupt");
        follow_result.unwrap();

        assert_eq!(calls, 1);
        assert_eq!(tokio::fs::read(path).await.unwrap(), Vec::<u8>::new());
    }

    #[tokio::test]
    async fn given_batches_when_stored_should_be_in_the_file_in_order_before_it_closes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("messages.bin");
        let path = path.to_str().unwrap();
        let (first, second) = (batch(&["one", "two"]), batch(&["three"]));
        let mut output = OutputFile::open(path).await.unwrap();

        output.store(&first).await.unwrap();
        output.store(&second).await.unwrap();
        output.flush().await.unwrap();

        assert_eq!(
            tokio::fs::read(path).await.unwrap(),
            stored_bytes(&[&first, &second]),
            "each batch is in the file once it is stored"
        );
    }

    #[test]
    fn given_message_when_formatted_should_be_one_tab_separated_row() {
        let line = row(false, 3, &IggyMessage::from("hello"));

        let fields: Vec<&str> = line.split('\t').collect();
        assert_eq!(fields.len(), 6);
        assert_eq!(fields[1], "3");
        assert_eq!(fields[4], "5");
        assert_eq!(fields[5], "hello");
    }

    #[test]
    fn given_payload_with_tab_and_newline_when_formatted_should_escape_them() {
        let line = row(false, 0, &IggyMessage::from("a\tb\nc"));

        assert_eq!(line.split('\t').count(), 6);
        assert!(line.ends_with("a\\tb\\nc"));
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn given_a_full_device_when_flushing_a_batch_should_fail() {
        let mut output = OutputFile::open("/dev/full").await.unwrap();
        output.store(&batch(&["lost"])).await.unwrap();

        let error = output
            .flush()
            .await
            .expect_err("a write that the device refused must fail the command");

        assert_eq!(error.kind(), std::io::ErrorKind::StorageFull);
    }
}
