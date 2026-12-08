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
    CLAP_INDENT, IggyCmdCommand, IggyCmdTest, IggyCmdTestCase, TestConsumerGroupId, TestHelpCmd,
    TestStreamId, TestTopicId, USAGE_PREFIX,
};
use assert_cmd::assert::Assert;
use async_trait::async_trait;
use iggy::prelude::Client;
use iggy::prelude::IggyExpiry;
use iggy::prelude::StreamCreateOptions;
use iggy::prelude::TopicCreateOptions;
use iggy::prelude::{Consumer, IggyMessage, Partitioning};
use predicates::str::{contains, starts_with};
use serial_test::parallel;
use std::str::FromStr;
use std::time::{Duration, Instant};

struct TestConsumerGroupGetCmd {
    stream_id: u32,
    stream_name: String,
    topic_id: u32,
    topic_name: String,
    group_id: u32,
    group_name: String,
    using_stream_id: TestStreamId,
    using_topic_id: TestTopicId,
    using_group_id: TestConsumerGroupId,
}

impl TestConsumerGroupGetCmd {
    #[expect(
        clippy::too_many_arguments,
        reason = "each argument sets one field of the test case, so a params struct would repeat the case struct"
    )]
    const fn new(
        stream_id: u32,
        stream_name: String,
        topic_id: u32,
        topic_name: String,
        group_id: u32,
        group_name: String,
        using_stream_id: TestStreamId,
        using_topic_id: TestTopicId,
        using_group_id: TestConsumerGroupId,
    ) -> Self {
        Self {
            stream_id,
            stream_name,
            topic_id,
            topic_name,
            group_id,
            group_name,
            using_stream_id,
            using_topic_id,
            using_group_id,
        }
    }

    fn to_args(&self) -> Vec<String> {
        let mut command = match self.using_stream_id {
            TestStreamId::Numeric => vec![format!("{}", self.stream_id)],
            TestStreamId::Named => vec![self.stream_name.clone()],
        };

        command.push(match self.using_topic_id {
            TestTopicId::Numeric => format!("{}", self.topic_id),
            TestTopicId::Named => self.topic_name.clone(),
        });

        command.push(match self.using_group_id {
            TestConsumerGroupId::Numeric => format!("{}", self.group_id),
            TestConsumerGroupId::Named => self.group_name.clone(),
        });

        command
    }
}

#[async_trait]
impl IggyCmdTestCase for TestConsumerGroupGetCmd {
    async fn prepare_server_state(&mut self, client: &dyn Client) {
        let stream = client
            .create_stream(&self.stream_name, &StreamCreateOptions::default())
            .await;
        assert!(stream.is_ok());
        let stream_details = stream.unwrap();
        self.stream_id = stream_details.id;

        let topic = client
            .create_topic(
                &self.stream_id.try_into().unwrap(),
                &self.topic_name,
                &TopicCreateOptions {
                    partitions_count: Some(1),
                    message_expiry: Some(IggyExpiry::NeverExpire),
                    ..TopicCreateOptions::default()
                },
            )
            .await;
        assert!(topic.is_ok());
        let topic_details = topic.unwrap();
        self.topic_id = topic_details.id;

        let consumer_group = client
            .create_consumer_group(
                &self.stream_id.try_into().unwrap(),
                &self.topic_id.try_into().unwrap(),
                &self.group_name,
            )
            .await;
        assert!(consumer_group.is_ok());
        let consumer_group_details = consumer_group.unwrap();
        self.group_id = consumer_group_details.id;
    }

    fn get_command(&self) -> IggyCmdCommand {
        IggyCmdCommand::new()
            .arg("consumer-group")
            .arg("get")
            .args(self.to_args())
            .with_env_credentials()
    }

    fn verify_command(&self, command_state: Assert) {
        let stream_id = match self.using_stream_id {
            TestStreamId::Numeric => format!("{}", self.stream_id),
            TestStreamId::Named => self.stream_name.clone(),
        };

        let topic_id = match self.using_topic_id {
            TestTopicId::Numeric => format!("{}", self.topic_id),
            TestTopicId::Named => self.topic_name.clone(),
        };

        let group_id = match self.using_group_id {
            TestConsumerGroupId::Numeric => format!("{}", self.group_id),
            TestConsumerGroupId::Named => self.group_name.clone(),
        };

        let start_message = format!(
            "Executing get consumer group with ID: {group_id} for topic with ID: {topic_id} and stream with ID: {stream_id}"
        );

        command_state
            .success()
            .stdout(starts_with(start_message))
            .stdout(contains(format!("Consumer group id   | {}", self.group_id)))
            .stdout(contains(format!(
                "Consumer group name | {}",
                self.group_name
            )));
    }

    async fn verify_server_state(&self, client: &dyn Client) {
        let consumer_group = client
            .delete_consumer_group(
                &self.stream_id.try_into().unwrap(),
                &self.topic_id.try_into().unwrap(),
                &self.group_name.clone().try_into().unwrap(),
            )
            .await;
        assert!(consumer_group.is_ok());

        let topic = client
            .delete_topic(
                &self.stream_id.try_into().unwrap(),
                &self.topic_id.try_into().unwrap(),
            )
            .await;
        assert!(topic.is_ok());

        let stream = client
            .delete_stream(&self.stream_id.try_into().unwrap())
            .await;
        assert!(stream.is_ok());
    }
}

struct TestConsumerGroupGetLagCmd {
    stream_name: String,
    topic_name: String,
    group_name: String,
    messages_count: u32,
    stored_offset: Option<u64>,
    stream_id: u32,
    topic_id: u32,
    group_id: u32,
}

impl TestConsumerGroupGetLagCmd {
    fn new(stored_offset: Option<u64>) -> Self {
        let label = if stored_offset.is_some() {
            "stored"
        } else {
            "no-offset"
        };
        Self {
            stream_name: format!("cg-get-lag-{label}-stream"),
            topic_name: format!("cg-get-lag-{label}-topic"),
            group_name: format!("cg-get-lag-{label}-group"),
            messages_count: 10,
            stored_offset,
            stream_id: 0,
            topic_id: 0,
            group_id: 0,
        }
    }
}

#[async_trait]
impl IggyCmdTestCase for TestConsumerGroupGetLagCmd {
    async fn prepare_server_state(&mut self, client: &dyn Client) {
        let stream = client
            .create_stream(&self.stream_name, &StreamCreateOptions::default())
            .await
            .unwrap();
        self.stream_id = stream.id;

        let topic = client
            .create_topic(
                &self.stream_id.try_into().unwrap(),
                &self.topic_name,
                &TopicCreateOptions {
                    partitions_count: Some(1),
                    message_expiry: Some(IggyExpiry::NeverExpire),
                    ..TopicCreateOptions::default()
                },
            )
            .await
            .unwrap();
        self.topic_id = topic.id;

        let consumer_group = client
            .create_consumer_group(
                &self.stream_id.try_into().unwrap(),
                &self.topic_id.try_into().unwrap(),
                &self.group_name,
            )
            .await
            .unwrap();
        self.group_id = consumer_group.id;

        if self.stored_offset.is_some() {
            let join_result = client
                .join_consumer_group(
                    &self.stream_id.try_into().unwrap(),
                    &self.topic_id.try_into().unwrap(),
                    &self.group_name.clone().try_into().unwrap(),
                )
                .await;
            assert!(
                join_result.is_ok(),
                "join_consumer_group failed: {:?}",
                join_result.err()
            );

            // The server fences a group offset write to the calling connection's
            // membership. Join returns before that assignment is visible.
            let deadline = Instant::now() + Duration::from_secs(10);
            let stream_id = self.stream_id.try_into().unwrap();
            let topic_id = self.topic_id.try_into().unwrap();
            let group_id = self.group_id.try_into().unwrap();
            loop {
                let group = client
                    .get_consumer_group(&stream_id, &topic_id, &group_id)
                    .await
                    .unwrap()
                    .unwrap();
                let owns_partition = group
                    .members
                    .iter()
                    .any(|member| member.partitions.contains(&0));
                if group.members_count == 1 && owns_partition {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "partition 0 was not assigned: {group:?}"
                );
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }

        let mut messages = (1..=self.messages_count)
            .map(|id| {
                IggyMessage::from_str(format!("Test message {id}").as_str()).expect("test message")
            })
            .collect::<Vec<_>>();
        client
            .send_messages(
                &self.stream_id.try_into().unwrap(),
                &self.topic_id.try_into().unwrap(),
                &Partitioning::partition_id(0),
                &mut messages,
            )
            .await
            .unwrap();

        if let Some(stored_offset) = self.stored_offset {
            let group_consumer = Consumer::group(self.group_name.clone().try_into().unwrap());
            client
                .store_consumer_offset(
                    &group_consumer,
                    &self.stream_id.try_into().unwrap(),
                    &self.topic_id.try_into().unwrap(),
                    Some(0),
                    stored_offset,
                )
                .await
                .unwrap();
        }
    }

    fn get_command(&self) -> IggyCmdCommand {
        IggyCmdCommand::new()
            .arg("consumer-group")
            .arg("get")
            .arg(self.stream_name.clone())
            .arg(self.topic_name.clone())
            .arg(self.group_name.clone())
            .with_env_credentials()
    }

    fn verify_command(&self, command_state: Assert) {
        let current_offset = self.messages_count - 1;
        let assertion = command_state.success();
        let stdout = std::str::from_utf8(&assertion.get_output().stdout)
            .expect("CLI output should be UTF-8");
        let rows = stdout
            .lines()
            .map(|line| line.split_whitespace().collect::<Vec<_>>().join(" "))
            .collect::<Vec<_>>();
        let partition_row = rows
            .iter()
            .find(|line| line.starts_with("0 |"))
            .unwrap_or_else(|| panic!("partition 0 row missing\n{stdout}"));
        let cells: Vec<&str> = partition_row.split(" | ").collect();
        assert_eq!(cells.len(), 5, "{stdout}");
        assert_eq!(cells[0], "0", "{stdout}");
        match self.stored_offset {
            Some(stored_offset) => {
                let lag = current_offset as u64 - stored_offset;
                assert!(cells[1].parse::<u32>().is_ok(), "{stdout}");
                assert_eq!(cells[2], current_offset.to_string(), "{stdout}");
                assert_eq!(cells[3], stored_offset.to_string(), "{stdout}");
                assert_eq!(cells[4], lag.to_string(), "{stdout}");
            }
            None => assert_eq!(cells[1..], ["-", "-", "-", "-"], "{stdout}"),
        }
    }

    async fn verify_server_state(&self, client: &dyn Client) {
        if self.stored_offset.is_some() {
            let _ = client
                .leave_consumer_group(
                    &self.stream_id.try_into().unwrap(),
                    &self.topic_id.try_into().unwrap(),
                    &self.group_name.clone().try_into().unwrap(),
                )
                .await;
        }
        client
            .delete_consumer_group(
                &self.stream_id.try_into().unwrap(),
                &self.topic_id.try_into().unwrap(),
                &self.group_name.clone().try_into().unwrap(),
            )
            .await
            .unwrap();
        client
            .delete_topic(
                &self.stream_id.try_into().unwrap(),
                &self.topic_id.try_into().unwrap(),
            )
            .await
            .unwrap();
        client
            .delete_stream(&self.stream_id.try_into().unwrap())
            .await
            .unwrap();
    }
}

#[tokio::test]
#[parallel]
pub async fn should_print_dashes_without_stored_offset() {
    let mut iggy_cmd_test = IggyCmdTest::default();
    iggy_cmd_test.setup().await;
    iggy_cmd_test
        .execute_test(TestConsumerGroupGetLagCmd::new(None))
        .await;
}

#[tokio::test]
#[parallel]
pub async fn should_show_lag_with_stored_offset() {
    let mut iggy_cmd_test = IggyCmdTest::default();
    iggy_cmd_test.setup().await;
    iggy_cmd_test
        .execute_test(TestConsumerGroupGetLagCmd::new(Some(3)))
        .await;
}

#[tokio::test]
#[parallel]
pub async fn should_be_successful() {
    let mut iggy_cmd_test = IggyCmdTest::default();

    let test_parameters = vec![
        (
            TestStreamId::Numeric,
            TestTopicId::Numeric,
            TestConsumerGroupId::Numeric,
        ),
        (
            TestStreamId::Numeric,
            TestTopicId::Numeric,
            TestConsumerGroupId::Named,
        ),
        (
            TestStreamId::Numeric,
            TestTopicId::Named,
            TestConsumerGroupId::Numeric,
        ),
        (
            TestStreamId::Numeric,
            TestTopicId::Named,
            TestConsumerGroupId::Named,
        ),
        (
            TestStreamId::Named,
            TestTopicId::Numeric,
            TestConsumerGroupId::Numeric,
        ),
        (
            TestStreamId::Named,
            TestTopicId::Numeric,
            TestConsumerGroupId::Named,
        ),
        (
            TestStreamId::Named,
            TestTopicId::Named,
            TestConsumerGroupId::Numeric,
        ),
        (
            TestStreamId::Named,
            TestTopicId::Named,
            TestConsumerGroupId::Named,
        ),
    ];

    iggy_cmd_test.setup().await;
    for (using_stream_id, using_topic_id, using_consumer_group_id) in test_parameters {
        iggy_cmd_test
            .execute_test(TestConsumerGroupGetCmd::new(
                1,
                String::from("stream"),
                2,
                String::from("topic"),
                3,
                String::from("consumer-group"),
                using_stream_id,
                using_topic_id,
                using_consumer_group_id,
            ))
            .await;
    }
}

#[tokio::test]
#[parallel]
pub async fn should_help_match() {
    let iggy_cmd_test = IggyCmdTest::help_message();

    iggy_cmd_test.execute_test_for_help_command(&TestHelpCmd::new(
        vec!["consumer-group", "get", "--help"],
        format!(
            r"Get details of a single consumer group with given ID for given stream ID and topic ID

Prints each partition, its current offset, its stored offset, and its lag.
A stored offset sets lag to the current offset minus the stored offset.
No stored offset prints "-" for the current offset, the stored offset, and the lag.
The topic reply's message count stays 0 until a report, so it is not the lag.

Stream ID can be specified as a stream name or ID
Topic ID can be specified as a topic name or ID
Consumer group ID can be specified as a consumer group name or ID

Examples:
 iggy consumer-group get 1 2 3
 iggy consumer-group get stream 2 3
 iggy consumer-group get 1 topic 3
 iggy consumer-group get 1 2 group
 iggy consumer-group get stream topic 3
 iggy consumer-group get 1 topic group
 iggy consumer-group get stream 2 group
 iggy consumer-group get stream topic group

{USAGE_PREFIX} consumer-group get <STREAM_ID> <TOPIC_ID> <GROUP_ID>

Arguments:
  <STREAM_ID>
          Stream ID to get consumer group
{CLAP_INDENT}
          Stream ID can be specified as a stream name or ID

  <TOPIC_ID>
          Topic ID to get consumer group
{CLAP_INDENT}
          Topic ID can be specified as a topic name or ID

  <GROUP_ID>
          Consumer group ID to get
{CLAP_INDENT}
          Consumer group ID can be specified as a consumer group name or ID

Options:
  -h, --help
          Print help (see a summary with '-h')
",
        ),
    ));
}

#[tokio::test]
#[parallel]
pub async fn should_short_help_match() {
    let iggy_cmd_test = IggyCmdTest::default();

    iggy_cmd_test.execute_test_for_help_command(&TestHelpCmd::new(
        vec!["consumer-group", "get", "-h"],
        format!(
            r"Get details of a single consumer group with given ID for given stream ID and topic ID

{USAGE_PREFIX} consumer-group get <STREAM_ID> <TOPIC_ID> <GROUP_ID>

Arguments:
  <STREAM_ID>  Stream ID to get consumer group
  <TOPIC_ID>   Topic ID to get consumer group
  <GROUP_ID>   Consumer group ID to get

Options:
  -h, --help  Print help (see more with '--help')
",
        ),
    ));
}
