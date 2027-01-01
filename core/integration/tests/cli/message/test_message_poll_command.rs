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

use crate::cli::common::{
    CLAP_INDENT, IggyCmdCommand, IggyCmdTest, IggyCmdTestCase, TestHelpCmd, USAGE_PREFIX,
};
use assert_cmd::assert::Assert;
use async_trait::async_trait;
use bytes::Bytes;
use iggy::prelude::*;
use integration::harness::cargo_bin_path;
use predicates::str::{contains, starts_with};
use serial_test::parallel;
use std::collections::BTreeMap;
use std::str::FromStr;

enum PollInput {
    Offset(u64),
    First,
    Next,
    Last,
    UnixMicros,
    Rfc3339,
    Since(&'static str),
}

struct TestMessagePollCmd {
    stream_name: String,
    topic_name: String,
    partitions_count: u32,
    messages: Vec<String>,
    partition_id: u32,
    message_count: usize,
    strategy: PollInput,
    show_headers: bool,
    headers: (HeaderKey, HeaderValue),
    // These will be populated after creating the resources
    actual_stream_id: Option<u32>,
    actual_topic_id: Option<u32>,
    cutoff: Option<IggyTimestamp>,
}

impl TestMessagePollCmd {
    #[expect(
        clippy::too_many_arguments,
        reason = "each argument sets one field of the test case, so a params struct would repeat the case struct"
    )]
    fn new(
        stream_name: String,
        topic_name: String,
        partitions_count: u32,
        messages: &[String],
        partition_id: u32,
        message_count: usize,
        strategy: PollInput,
        show_headers: bool,
        headers: (HeaderKey, HeaderValue),
    ) -> Self {
        assert!(partition_id < partitions_count);
        assert!(message_count < messages.len());
        Self {
            stream_name,
            topic_name,
            partitions_count,
            messages: messages.to_owned(),
            partition_id,
            message_count,
            strategy,
            show_headers,
            headers,
            actual_stream_id: None,
            actual_topic_id: None,
            cutoff: None,
        }
    }

    fn to_args(&self) -> Vec<String> {
        let mut command = match self.strategy {
            PollInput::Offset(offset) => vec!["--offset".into(), offset.to_string()],
            PollInput::UnixMicros => vec![
                "--timestamp".into(),
                self.cutoff.unwrap().as_micros().to_string(),
            ],
            PollInput::Rfc3339 => vec![
                "--timestamp".into(),
                self.cutoff.unwrap().to_rfc3339_string(),
            ],
            PollInput::Since(duration) => vec!["--since".into(), duration.into()],
            PollInput::First => vec!["--first".into()],
            PollInput::Next => vec!["--next".into()],
            PollInput::Last => vec!["--last".into()],
        };

        command.extend(vec![
            "--message-count".into(),
            format!("{}", self.message_count),
        ]);

        if self.show_headers {
            command.extend(vec!["--show-headers".into()]);
        }

        // Use actual stream ID if available, otherwise use stream name as fallback
        if let Some(stream_id) = self.actual_stream_id {
            command.push(format!("{stream_id}"));
        } else {
            command.push(self.stream_name.clone());
        }

        // Use actual topic ID if available, otherwise use topic name as fallback
        if let Some(topic_id) = self.actual_topic_id {
            command.push(format!("{topic_id}"));
        } else {
            command.push(self.topic_name.clone());
        }

        command.push(format!("{}", self.partition_id));

        command
    }
}

#[async_trait]
impl IggyCmdTestCase for TestMessagePollCmd {
    async fn prepare_server_state(&mut self, client: &dyn Client) {
        let stream = client
            .create_stream(&self.stream_name, &StreamCreateOptions::default())
            .await;
        assert!(stream.is_ok());
        let stream = stream.unwrap();
        self.actual_stream_id = Some(stream.id);

        let topic = client
            .create_topic(
                &stream.id.try_into().unwrap(),
                &self.topic_name,
                &TopicCreateOptions {
                    partitions_count: Some(self.partitions_count),
                    message_expiry: Some(IggyExpiry::NeverExpire),
                    ..TopicCreateOptions::default()
                },
            )
            .await;
        assert!(topic.is_ok());
        let topic = topic.unwrap();
        self.actual_topic_id = Some(topic.id);

        let mut messages = self
            .messages
            .iter()
            .map(|s| {
                let payload = Bytes::from(s.as_bytes().to_vec());
                IggyMessage::builder()
                    .payload(payload)
                    .user_headers(BTreeMap::from([self.headers.clone()]))
                    .build()
                    .expect("Failed to create message with headers")
            })
            .collect::<Vec<_>>();

        let stream_id = stream.id.try_into().unwrap();
        let topic_id = topic.id.try_into().unwrap();
        let partitioning = Partitioning::partition_id(self.partition_id);
        let mut batch = messages.as_mut_slice();
        let use_second_batch_time =
            matches!(self.strategy, PollInput::UnixMicros | PollInput::Rfc3339);
        if use_second_batch_time {
            // Give the first message its own broker timestamp, before the cutoff.
            let (first, rest) = batch.split_at_mut(1);
            client
                .send_messages(&stream_id, &topic_id, &partitioning, first)
                .await
                .unwrap();
            batch = rest;
        }
        client
            .send_messages(&stream_id, &topic_id, &partitioning, batch)
            .await
            .unwrap();

        if use_second_batch_time {
            let at_cutoff = client
                .poll_messages(
                    &stream_id,
                    &topic_id,
                    self.partition_id,
                    &Consumer::default(),
                    &PollingStrategy::offset(1),
                    PollOptions::default(),
                )
                .await
                .unwrap();
            self.cutoff = Some(at_cutoff.messages[0].header.timestamp.into());
        }
    }

    fn get_command(&self) -> IggyCmdCommand {
        IggyCmdCommand::new()
            .arg("message")
            .arg("poll")
            .args(self.to_args())
            .with_env_credentials()
    }

    fn verify_command(&self, command_state: Assert) {
        let stream_id = self.actual_stream_id.map_or_else(
            || self.stream_name.clone(),
            |stream_id| format!("{stream_id}"),
        );

        let topic_id = self
            .actual_topic_id
            .map_or_else(|| self.topic_name.clone(), |topic_id| format!("{topic_id}"));

        let polled_status = match self.message_count {
            1 => "Polled 1 message".into(),
            _ => format!("Polled {} messages", self.message_count),
        };

        let message = format!(
            "Executing poll messages from topic ID: {} and stream with ID: {}\nPolled messages from topic with ID: {} and stream with ID: {} (from partition with ID: {})\n{polled_status}",
            topic_id, stream_id, topic_id, stream_id, self.partition_id
        );

        let mut status = command_state.success().stdout(starts_with(message));

        if self.show_headers {
            status = status
                .stdout(contains(format!(
                    "Header: {}",
                    self.headers.0.to_string_value()
                )))
                .stdout(contains(self.headers.1.kind().to_string()))
                .stdout(contains(self.headers.1.to_string_value()).count(self.message_count));
        }

        // Check if messages are printed based on the strategy
        match self.strategy {
            PollInput::Offset(offset) => {
                self.messages
                    .iter()
                    .skip(usize::try_from(offset).unwrap())
                    .take(self.message_count)
                    .fold(status, |status, message| status.stdout(contains(message)));
            }
            PollInput::First | PollInput::Next | PollInput::Since(_) => {
                self.messages
                    .iter()
                    .take(self.message_count)
                    .fold(status, |status, message| status.stdout(contains(message)));
            }
            PollInput::Last => {
                self.messages
                    .iter()
                    .rev()
                    .take(self.message_count)
                    .fold(status, |status, message| status.stdout(contains(message)));
            }
            PollInput::UnixMicros | PollInput::Rfc3339 => {
                self.messages[1..]
                    .iter()
                    .take(self.message_count)
                    .fold(status, |status, message| status.stdout(contains(message)));
            }
        }
    }

    async fn verify_server_state(&self, client: &dyn Client) {
        if let (Some(stream_id), Some(topic_id)) = (self.actual_stream_id, self.actual_topic_id) {
            let topic = client
                .delete_topic(
                    &stream_id.try_into().unwrap(),
                    &topic_id.try_into().unwrap(),
                )
                .await;
            assert!(topic.is_ok());

            let stream = client.delete_stream(&stream_id.try_into().unwrap()).await;
            assert!(stream.is_ok());
        }
    }
}

#[tokio::test]
#[parallel]
pub async fn should_be_successful() {
    let mut iggy_cmd_test = IggyCmdTest::default();

    let test_messages: Vec<String> = vec![
        "Lorem ipsum dolor sit amet, consectetur adipiscing elit".into(),
        "sed do eiusmod tempor incididunt ut labore et dolore magna aliqua".into(),
        "Ut enim ad minim veniam, quis nostrud exercitation ullamco laboris".into(),
        "nisi ut aliquip ex ea commodo consequat".into(),
        "Duis aute irure dolor in reprehenderit in voluptate velit esse".into(),
        "cillum dolore eu fugiat nulla pariatur".into(),
        "Excepteur sint occaecat cupidatat non proident, sunt in culpa".into(),
        "qui officia deserunt mollit anim id est laborum".into(),
        "Sed ut perspiciatis unde omnis iste natus error sit voluptatem".into(),
        "accusantium doloremque laudantium, totam rem aperiam, eaque ipsa".into(),
    ];

    let test_headers = (
        HeaderKey::from_str("key1").unwrap(),
        HeaderValue::from_str("value1").unwrap(),
    );

    let test_parameters = [
        (0, 1, PollInput::Offset(0), true),
        (1, 5, PollInput::Offset(0), true),
        (2, 3, PollInput::Offset(3), true),
        (3, 5, PollInput::First, true),
        (0, 4, PollInput::Last, true),
        (1, 3, PollInput::Next, false),
        (0, 2, PollInput::UnixMicros, false),
        (0, 2, PollInput::Rfc3339, false),
        (0, 2, PollInput::Since("1h"), false),
    ];

    iggy_cmd_test.setup().await;
    for (partition_id, message_count, strategy, show_headers) in test_parameters {
        iggy_cmd_test
            .execute_test(TestMessagePollCmd::new(
                String::from("stream"),
                String::from("topic"),
                4,
                &test_messages,
                partition_id,
                message_count,
                strategy,
                show_headers,
                test_headers.clone(),
            ))
            .await;
    }
}

#[test]
fn given_since_without_a_unit_when_polling_should_report_a_clap_error() {
    assert_cmd::Command::new(cargo_bin_path("iggy").unwrap())
        .args(["message", "poll", "--since", "3600", "stream", "topic", "0"])
        .assert()
        .code(2)
        .stderr(contains("invalid value '3600' for '--since <DURATION>'"));
}

#[tokio::test]
#[parallel]
pub async fn should_help_match() {
    let iggy_cmd_test = IggyCmdTest::help_message();

    iggy_cmd_test
        .execute_test_for_help_command(&TestHelpCmd::new(
            vec!["message", "poll", "--help"],
            format!(
                r"Poll messages from given topic ID and given stream ID

Stream ID can be specified as a stream name or ID
Topic ID can be specified as a topic name or ID

Examples:
 iggy message poll --offset 0 1 2 1
 iggy message poll --offset 0 stream 2 1
 iggy message poll --offset 0 1 topic 1
 iggy message poll --offset 0 stream topic 1
 iggy message poll --timestamp 2026-10-08T10:00:00Z stream topic 1
 iggy message poll --timestamp 1791453600000000 stream topic 1
 iggy message poll --since 15min stream topic 1
 iggy message poll --first --follow stream topic 0
 iggy message poll --consumer-group group --next stream topic
 iggy message poll --consumer-group group --next --follow stream topic

{USAGE_PREFIX} message poll [OPTIONS] <--offset <OFFSET>|--first|--last|--next|--timestamp <TIME>|--since <DURATION>> <STREAM_ID> <TOPIC_ID> [PARTITION_ID]

Arguments:
  <STREAM_ID>
          ID of the stream from which message will be polled
{CLAP_INDENT}
          Stream ID can be specified as a stream name or ID

  <TOPIC_ID>
          ID of the topic from which message will be polled
{CLAP_INDENT}
          Topic ID can be specified as a topic name or ID

  [PARTITION_ID]
          Partition ID from which message will be polled
{CLAP_INDENT}
          Required unless a consumer group is set with --consumer-group,
          in which case the server assigns the partitions to the group member.

Options:
  -m, --message-count <MESSAGE_COUNT>
          Number of messages to poll
{CLAP_INDENT}
          [default: 1]

  -a, --auto-commit
          Auto commit offset
{CLAP_INDENT}
          Flag indicates whether to commit offset on the server automatically
          after polling the messages.

  -o, --offset <OFFSET>
          Polling strategy - offset to start polling messages from
{CLAP_INDENT}
          Offset must be specified as a number

  -f, --first
          Polling strategy - start polling from the first message in the partition

  -l, --last
          Polling strategy - start polling from the last message in the partition

  -n, --next
          Polling strategy - start polling from the next message
{CLAP_INDENT}
          Start polling after the last polled message based
          on the stored consumer offset

      --timestamp <TIME>
          Polling strategy - start at or after the given timestamp
{CLAP_INDENT}
          Use an RFC 3339 timestamp, Unix microseconds, or a positive duration such as 15min.
          Relative durations use the CLI host's clock.

      --since <DURATION>
          Polling strategy - look back from the CLI host's current time (e.g. 15min)

  -c, --consumer <CONSUMER>
          Regular consumer which will poll messages
{CLAP_INDENT}
          Consumer ID can be specified as a consumer name or ID
{CLAP_INDENT}
          [default: 0]

  -g, --consumer-group <CONSUMER_GROUP>
          Name of the consumer group which will poll messages
{CLAP_INDENT}
          The CLI joins the group, polls the partitions that the server assigns
          to it and leaves the group on exit, also after Ctrl-C or an error.
          The group must already exist. Cannot be combined with --consumer,
          --offset or PARTITION_ID. A number is also read as a name, so use
          the group name rather than its ID.
{CLAP_INDENT}
          With --auto-commit, the group offset moves past each message once it
          is printed. Requires --next.

      --follow
          Keep polling until interrupted with Ctrl-C
{CLAP_INDENT}
          Follow one partition or a consumer group. Each message is printed as it arrives.
          A partition poll continues from the next offset after each batch.
          Only --auto-commit updates the stored offset.
          Cannot be combined with --message-count. With --consumer-group and
          without this flag, the command stops after --message-count messages
          or once no message arrives for five seconds.

  -s, --show-headers
          Include the message headers in the output
{CLAP_INDENT}
          Flag indicates whether to include headers in the output
          after polling the messages.

      --output-file <OUTPUT_FILE>
          Store polled message into file in binary format
{CLAP_INDENT}
          Polled messages will be stored in the file in binary format.
          File can be used to replay the messages later. If the file
          already exists, the messages will be appended to the file.
          If the file does not exist, it will be created.
          If the file is not specified, the messages will be printed
          to the standard output.

  -h, --help
          Print help (see a summary with '-h')
",
            ),
        ))
        ;
}

#[tokio::test]
#[parallel]
pub async fn should_short_help_match() {
    let iggy_cmd_test = IggyCmdTest::default();

    iggy_cmd_test
        .execute_test_for_help_command(&TestHelpCmd::new(
            vec!["message", "poll", "-h"],
            format!(
                r"Poll messages from given topic ID and given stream ID

{USAGE_PREFIX} message poll [OPTIONS] <--offset <OFFSET>|--first|--last|--next|--timestamp <TIME>|--since <DURATION>> <STREAM_ID> <TOPIC_ID> [PARTITION_ID]

Arguments:
  <STREAM_ID>     ID of the stream from which message will be polled
  <TOPIC_ID>      ID of the topic from which message will be polled
  [PARTITION_ID]  Partition ID from which message will be polled

Options:
  -m, --message-count <MESSAGE_COUNT>    Number of messages to poll [default: 1]
  -a, --auto-commit                      Auto commit offset
  -o, --offset <OFFSET>                  Polling strategy - offset to start polling messages from
  -f, --first                            Polling strategy - start polling from the first message in the partition
  -l, --last                             Polling strategy - start polling from the last message in the partition
  -n, --next                             Polling strategy - start polling from the next message
      --timestamp <TIME>                 Polling strategy - start at or after the given timestamp
      --since <DURATION>                 Polling strategy - look back from the CLI host's current time (e.g. 15min)
  -c, --consumer <CONSUMER>              Regular consumer which will poll messages [default: 0]
  -g, --consumer-group <CONSUMER_GROUP>  Name of the consumer group which will poll messages
      --follow                           Keep polling until interrupted with Ctrl-C
  -s, --show-headers                     Include the message headers in the output
      --output-file <OUTPUT_FILE>        Store polled message into file in binary format
  -h, --help                             Print help (see more with '--help')
",
            ),
        ))
        ;
}
