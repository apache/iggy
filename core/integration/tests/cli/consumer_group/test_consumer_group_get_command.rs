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
use integration::harness::{wait_for_consumer_group_assignment, wait_for_topic_messages_count};
use predicates::str::{contains, starts_with};
use serial_test::parallel;
use std::str::FromStr;
use std::time::Duration;

const ASSIGNMENT_TIMEOUT: Duration = Duration::from_secs(10);
const MESSAGES_COUNT: u64 = 10;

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
    group: TestConsumerGroupGetCmd,
    stored_offset: Option<u64>,
    owner: Option<u32>,
    commit_budget: Duration,
}

impl TestConsumerGroupGetLagCmd {
    fn new(stored_offset: Option<u64>, commit_budget: Duration) -> Self {
        Self {
            group: TestConsumerGroupGetCmd::new(
                0,
                "stream".to_owned(),
                0,
                "topic".to_owned(),
                0,
                "group".to_owned(),
                TestStreamId::Named,
                TestTopicId::Named,
                TestConsumerGroupId::Named,
            ),
            stored_offset,
            owner: None,
            commit_budget,
        }
    }
}

#[async_trait]
impl IggyCmdTestCase for TestConsumerGroupGetLagCmd {
    async fn prepare_server_state(&mut self, client: &dyn Client) {
        self.group.prepare_server_state(client).await;
        let stream_id = self.group.stream_id.try_into().unwrap();
        let topic_id = self.group.topic_id.try_into().unwrap();
        let mut messages = (1..=MESSAGES_COUNT)
            .map(|id| IggyMessage::from_str(&format!("Test message {id}")).expect("test message"))
            .collect::<Vec<_>>();
        client
            .send_messages(
                &stream_id,
                &topic_id,
                &Partitioning::partition_id(0),
                &mut messages,
            )
            .await
            .expect("send messages");

        let Some(stored_offset) = self.stored_offset else {
            wait_for_topic_messages_count(
                client,
                &stream_id,
                &topic_id,
                MESSAGES_COUNT,
                self.commit_budget,
            )
            .await;
            return;
        };

        let group_id = self.group.group_id.try_into().unwrap();
        client
            .join_consumer_group(&stream_id, &topic_id, &group_id)
            .await
            .expect("join consumer group");
        let group = wait_for_consumer_group_assignment(
            client,
            &stream_id,
            &topic_id,
            &group_id,
            1,
            ASSIGNMENT_TIMEOUT,
        )
        .await;
        let member = group
            .members
            .iter()
            .find(|member| member.partitions.contains(&0))
            .expect("partition 0 should have an owner");
        self.owner = Some(member.id);
        client
            .store_consumer_offset(
                &Consumer::group(group_id),
                &stream_id,
                &topic_id,
                Some(0),
                stored_offset,
            )
            .await
            .expect("store group offset");
    }

    fn get_command(&self) -> IggyCmdCommand {
        self.group.get_command()
    }

    fn verify_command(&self, command_state: Assert) {
        let assertion = command_state.success();
        let stdout = std::str::from_utf8(&assertion.get_output().stdout)
            .expect("CLI output should be UTF-8");
        let current_offset = MESSAGES_COUNT - 1;
        let expected = self.stored_offset.map_or_else(
            || format!("0 | - | {current_offset} | - | {MESSAGES_COUNT}"),
            |stored_offset| {
                let owner = self
                    .owner
                    .expect("assignment observed before storing offset");
                let lag = current_offset - stored_offset;
                format!("0 | {owner} | {current_offset} | {stored_offset} | {lag}")
            },
        );
        assert!(
            stdout
                .lines()
                .any(|line| line.split_whitespace().eq(expected.split_whitespace())),
            "missing partition row {expected:?}\n{stdout}"
        );
    }

    async fn verify_server_state(&self, client: &dyn Client) {
        if self.owner.is_some() {
            client
                .leave_consumer_group(
                    &self.group.stream_id.try_into().unwrap(),
                    &self.group.topic_id.try_into().unwrap(),
                    &self.group.group_id.try_into().unwrap(),
                )
                .await
                .expect("leave consumer group");
        }
        self.group.verify_server_state(client).await;
    }
}

#[tokio::test]
#[parallel]
pub async fn should_show_message_count_as_lag_without_stored_offset() {
    let mut iggy_cmd_test = IggyCmdTest::default();
    iggy_cmd_test.setup().await;
    iggy_cmd_test
        .execute_test(TestConsumerGroupGetLagCmd::new(
            None,
            iggy_cmd_test.backup_commit_budget(),
        ))
        .await;
}

#[tokio::test]
#[parallel]
pub async fn should_show_lag_with_stored_offset() {
    let mut iggy_cmd_test = IggyCmdTest::default();
    iggy_cmd_test.setup().await;
    iggy_cmd_test
        .execute_test(TestConsumerGroupGetLagCmd::new(
            Some(3),
            iggy_cmd_test.backup_commit_budget(),
        ))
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

Shows each partition, its member, current and stored offsets, and lag.
Lag is the current offset minus the stored offset, with a minimum of zero.
Without a stored offset (-), lag is the partition's reported message count.
Partition statistics can be stale.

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
