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

use crate::cli::common::{IggyCmdCommand, IggyCmdTest, IggyCmdTestCase};
use assert_cmd::assert::Assert;
use async_trait::async_trait;
use iggy::prelude::{Client, PageQuery};
use predicates::str::{contains, is_match};
use serial_test::parallel;

const NODE_NAME: &str = "joiner";

/// What `admit` prints before it sends the request, to the end of stdout.
const PRINTED_RETRY: &str = r"Join secret: [0-9a-f]{64}\nRepeat a lost request with --request-id [0-9a-f]{32} --expires-at [0-9]+ and the printed join secret in --secret or IGGY_CLUSTER_JOIN_SECRET\n\z";

struct TestClusterAdmitCmd {
    quiet: bool,
}

#[async_trait]
impl IggyCmdTestCase for TestClusterAdmitCmd {
    async fn prepare_server_state(&mut self, _client: &dyn Client) {}

    fn get_command(&self) -> IggyCmdCommand {
        let command = if self.quiet {
            IggyCmdCommand::new().opt("--quiet")
        } else {
            IggyCmdCommand::new()
        };
        command
            .arg("cluster")
            .arg("admit")
            .arg(NODE_NAME)
            .arg("127.0.0.1")
            .arg("8091")
            .with_env_credentials()
    }

    fn verify_command(&self, command_state: Assert) {
        let executing = if self.quiet {
            String::new()
        } else {
            format!(r"Executing admit cluster node: {NODE_NAME} at 127\.0\.0\.1 port 8091\n")
        };
        command_state
            .failure()
            .stdout(is_match(format!(r"\A{executing}{PRINTED_RETRY}")).expect("a valid pattern"))
            .stderr(contains(format!(
                "Problem admitting cluster node: {NODE_NAME}"
            )));
    }

    async fn verify_server_state(&self, client: &dyn Client) {
        let members = client
            .get_cluster_members_page(&PageQuery::default())
            .await
            .expect("the members read");
        assert_eq!(
            members.active_operation, None,
            "a refused admission leaves no operation"
        );
    }
}

#[tokio::test]
#[parallel]
pub async fn should_print_the_join_secret_before_a_refused_admission() {
    let mut iggy_cmd_test = IggyCmdTest::default();
    iggy_cmd_test.setup().await;
    for quiet in [false, true] {
        iggy_cmd_test
            .execute_test(TestClusterAdmitCmd { quiet })
            .await;
    }
}
