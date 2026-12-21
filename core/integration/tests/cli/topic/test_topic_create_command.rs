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
    CLAP_INDENT, IggyCmdCommand, IggyCmdTest, IggyCmdTestCase, TestHelpCmd, TestStreamId,
    USAGE_PREFIX, printed_id,
};
use assert_cmd::assert::Assert;
use async_trait::async_trait;
use humantime::Duration as HumanDuration;
use iggy::prelude::Client;
use iggy::prelude::CompressionAlgorithm;
use iggy::prelude::IggyByteSize;
use iggy::prelude::IggyExpiry;
use iggy::prelude::MaxTopicSize;
use iggy::prelude::StreamCreateOptions;
use iggy::prelude::TopicCreateOptions;
use predicates::str::diff;
use serial_test::parallel;
use std::str::FromStr;
use std::sync::OnceLock;
use std::time::Duration;

struct TestTopicCreateCmd {
    stream_id: u32,
    stream_name: String,
    topic_name: String,
    partitions_count: u32,
    compression_algorithm: CompressionAlgorithm,
    message_expiry: Option<Vec<String>>,
    max_topic_size: MaxTopicSize,
    using_identifier: TestStreamId,
    printed_id: OnceLock<u32>,
}

impl TestTopicCreateCmd {
    #[expect(
        clippy::too_many_arguments,
        reason = "each argument sets one field of the test case, so a params struct would repeat the case struct"
    )]
    const fn new(
        stream_id: u32,
        stream_name: String,
        topic_name: String,
        partitions_count: u32,
        compression_algorithm: CompressionAlgorithm,
        message_expiry: Option<Vec<String>>,
        max_topic_size: MaxTopicSize,
        using_identifier: TestStreamId,
    ) -> Self {
        Self {
            stream_id,
            stream_name,
            topic_name,
            partitions_count,
            compression_algorithm,
            message_expiry,
            max_topic_size,
            using_identifier,
            printed_id: OnceLock::new(),
        }
    }

    fn to_args(&self) -> Vec<String> {
        let mut args = Vec::new();

        match self.using_identifier {
            TestStreamId::Numeric => args.extend(vec![format!("{}", self.stream_id)]),
            TestStreamId::Named => args.extend(vec![self.stream_name.clone()]),
        }

        args.push(self.topic_name.clone());
        args.push(format!("{}", self.partitions_count));
        args.push(format!("{}", self.compression_algorithm));
        args.extend(self.message_expiry.clone().unwrap_or_default());
        args.push("--max-topic-size".to_string());
        args.push(format!("{}", self.max_topic_size));

        args
    }
}

#[async_trait]
impl IggyCmdTestCase for TestTopicCreateCmd {
    async fn prepare_server_state(&mut self, client: &dyn Client) {
        let stream = client
            .create_stream(&self.stream_name, &StreamCreateOptions::default())
            .await;
        assert!(stream.is_ok());

        // A topic that already exists takes ID 0, so the new topic gets a nonzero ID.
        client
            .create_topic(
                &self.stream_name.clone().try_into().unwrap(),
                &format!("{}-neighbor", self.topic_name),
                &TopicCreateOptions::default(),
            )
            .await
            .expect("create neighbor topic");
    }

    fn get_command(&self) -> IggyCmdCommand {
        IggyCmdCommand::new()
            .arg("topic")
            .arg("create")
            .args(self.to_args())
            .with_env_credentials()
    }

    fn verify_command(&self, command_state: Assert) {
        let stream_id = match self.using_identifier {
            TestStreamId::Numeric => format!("{}", self.stream_id),
            TestStreamId::Named => self.stream_name.clone(),
        };
        let partitions_count = self.partitions_count;
        let topic_name = &self.topic_name;
        let compression_algorithm = &self.compression_algorithm;
        let message_expiry = self.message_expiry.as_ref().map_or_else(
            || IggyExpiry::ServerDefault.to_string(),
            |value| value.join(" "),
        );

        let max_topic_size = self.max_topic_size.to_string();

        let topic_id = printed_id(
            &command_state,
            &format!("Topic with name: {topic_name}, ID: "),
        );
        self.printed_id
            .set(topic_id)
            .expect("verify_command runs once");

        let message = format!(
            "Executing create topic with name: {topic_name}, message expiry: {message_expiry}, \
            compression algorithm: {compression_algorithm}, max topic size: {max_topic_size} \
            in stream with ID: {stream_id}\n\
            Topic with name: {topic_name}, ID: {topic_id}, partitions count: {partitions_count}, compression algorithm: {compression_algorithm}, message expiry: {message_expiry}, \
            max topic size: {max_topic_size} created in stream with ID: {stream_id}\n",
        );

        command_state.success().stdout(diff(message));
    }

    async fn verify_server_state(&self, client: &dyn Client) {
        let topic = client
            .get_topic(
                &self.stream_name.clone().try_into().unwrap(),
                &self.topic_name.clone().try_into().unwrap(),
            )
            .await;
        assert!(topic.is_ok());
        let topic_details = topic.unwrap().expect("Topic not found");
        assert_eq!(topic_details.name, self.topic_name);
        assert_eq!(self.printed_id.get().copied(), Some(topic_details.id));
        assert_eq!(topic_details.partitions_count, self.partitions_count);
        assert_eq!(topic_details.messages_count, 0);

        if self.message_expiry.is_some() {
            let duration: Duration = *self
                .message_expiry
                .clone()
                .unwrap()
                .join(" ")
                .parse::<HumanDuration>()
                .unwrap();
            assert_eq!(
                topic_details.resolved_options().message_expiry,
                IggyExpiry::ExpireDuration(duration.into())
            );
        }

        let delete_topic = client
            .delete_topic(
                &self.stream_name.clone().try_into().unwrap(),
                &self.topic_name.clone().try_into().unwrap(),
            )
            .await;
        assert!(delete_topic.is_ok());

        let delete_stream = client
            .delete_stream(&self.stream_name.clone().try_into().unwrap())
            .await;
        assert!(delete_stream.is_ok());
    }
}

#[tokio::test]
#[parallel]
pub async fn should_be_successful() {
    let mut iggy_cmd_test = IggyCmdTest::default();

    iggy_cmd_test.setup().await;
    iggy_cmd_test
        .execute_test(TestTopicCreateCmd::new(
            0,
            String::from("main"),
            String::from("sync"),
            1,
            CompressionAlgorithm::default(),
            None,
            MaxTopicSize::ServerDefault,
            TestStreamId::Named,
        ))
        .await;
    iggy_cmd_test
        .execute_test(TestTopicCreateCmd::new(
            1,
            String::from("testing"),
            String::from("topic"),
            5,
            CompressionAlgorithm::default(),
            None,
            MaxTopicSize::ServerDefault,
            TestStreamId::Named,
        ))
        .await;
    iggy_cmd_test
        .execute_test(TestTopicCreateCmd::new(
            2,
            String::from("prod"),
            String::from("named"),
            1,
            CompressionAlgorithm::default(),
            Some(vec![String::from("3days"), String::from("5s")]),
            MaxTopicSize::Unlimited,
            TestStreamId::Named,
        ))
        .await;
    iggy_cmd_test
        .execute_test(TestTopicCreateCmd::new(
            3,
            String::from("big"),
            String::from("probe"),
            2,
            CompressionAlgorithm::default(),
            Some(vec![
                String::from("1day"),
                String::from("1h"),
                String::from("1m"),
                String::from("1s"),
            ]),
            MaxTopicSize::Custom(IggyByteSize::from_str("2GiB").unwrap()),
            TestStreamId::Named,
        ))
        .await;
}

#[tokio::test]
#[parallel]
pub async fn should_help_match() {
    let iggy_cmd_test = IggyCmdTest::help_message();

    iggy_cmd_test
        .execute_test_for_help_command(&TestHelpCmd::new(
            vec!["topic", "create", "--help"],
            format!(
                r#"Create topic with given name, number of partitions, compression algorithm and expiry time for given stream ID

Stream ID can be specified as a stream name or ID
The server assigns the topic ID. The legacy --topic-id flag is ignored.

Examples
 iggy topic create 1 sensor1 2 gzip 15days
 iggy topic create prod sensor2 2 none
 iggy topic create test debugs 2 gzip 1day 1hour 1min 1sec
 iggy topic create -t 3 1 sensor3 2 none unlimited

{USAGE_PREFIX} topic create [OPTIONS] <STREAM_ID> <NAME> <PARTITIONS_COUNT> <COMPRESSION_ALGORITHM> [MESSAGE_EXPIRY]...

Arguments:
  <STREAM_ID>
          Stream ID to create topic
{CLAP_INDENT}
          Stream ID can be specified as a stream name or ID

  <NAME>
          Name of the topic

  <PARTITIONS_COUNT>
          Number of partitions inside the topic

  <COMPRESSION_ALGORITHM>
          Compression metadata (none or gzip). Payload compression is not implemented

  [MESSAGE_EXPIRY]...
          Message expiry time in human-readable format like "unlimited" or "15days 2min 2s"
{CLAP_INDENT}
          Skipping this parameter or using "server_default" creates a topic with no message expiry.
{CLAP_INDENT}
          [default: server_default]

Options:
  -t, --topic-id <TOPIC_ID>
          Legacy topic ID flag (ignored)

  -m, --max-topic-size <MAX_TOPIC_SIZE>
          Max topic size in human-readable format like "unlimited" or "15GB"
{CLAP_INDENT}
          Skipping this parameter or using "server_default" creates a topic with unlimited size.
          A finite size cannot be lower than the topic segment size.
{CLAP_INDENT}
          [default: server_default]

      --durability <DURABILITY>
          Message completion policy: replicated or persisted. Both policies store messages on disk

          Possible values:
          - replicated: Quorum commit without an additional stable-storage barrier
          - persisted:  Quorum commit backed by recoverable stable-storage copies
{CLAP_INDENT}
          [default: replicated]

      --consumer-offset-durability <CONSUMER_OFFSET_DURABILITY>
          Offset completion policy: replicated or persisted. Independent of message durability

          Possible values:
          - replicated: Quorum commit without an additional stable-storage barrier
          - persisted:  Quorum commit backed by recoverable stable-storage copies
{CLAP_INDENT}
          [default: replicated]

      --set <KEY=VALUE>
          Additional topic option as key=value, repeatable
{CLAP_INDENT}
          Values are sent as strings and parsed server-side through each option's
          own FromStr (e.g. --set segment_size=128MiB). The server rejects keys it
          does not support; run "iggy options topic" to list the ones it accepts.

  -h, --help
          Print help (see a summary with '-h')
"#,
        )))
        ;
}

#[tokio::test]
#[parallel]
pub async fn should_short_help_match() {
    let iggy_cmd_test = IggyCmdTest::default();

    iggy_cmd_test
        .execute_test_for_help_command(&TestHelpCmd::new(
            vec!["topic", "create", "-h"],
            format!(
                r#"Create topic with given name, number of partitions, compression algorithm and expiry time for given stream ID

{USAGE_PREFIX} topic create [OPTIONS] <STREAM_ID> <NAME> <PARTITIONS_COUNT> <COMPRESSION_ALGORITHM> [MESSAGE_EXPIRY]...

Arguments:
  <STREAM_ID>              Stream ID to create topic
  <NAME>                   Name of the topic
  <PARTITIONS_COUNT>       Number of partitions inside the topic
  <COMPRESSION_ALGORITHM>  Compression metadata (none or gzip). Payload compression is not implemented
  [MESSAGE_EXPIRY]...      Message expiry time in human-readable format like "unlimited" or "15days 2min 2s" [default: server_default]

Options:
  -t, --topic-id <TOPIC_ID>                                      Legacy topic ID flag (ignored)
  -m, --max-topic-size <MAX_TOPIC_SIZE>                          Max topic size in human-readable format like "unlimited" or "15GB" [default: server_default]
      --durability <DURABILITY>                                  Message completion policy: replicated or persisted. Both policies store messages on disk [default: replicated] [possible values:
                                                                 replicated, persisted]
      --consumer-offset-durability <CONSUMER_OFFSET_DURABILITY>  Offset completion policy: replicated or persisted. Independent of message durability [default: replicated] [possible values:
                                                                 replicated, persisted]
      --set <KEY=VALUE>                                          Additional topic option as key=value, repeatable
  -h, --help                                                     Print help (see more with '--help')
"#,
            ),
        ))
        ;
}
