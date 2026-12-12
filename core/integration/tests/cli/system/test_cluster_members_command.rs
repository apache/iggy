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

use crate::cli::common::list_runs::{ListRun, NEXT};
use crate::cli::common::{IggyCmdCommand, IggyCmdTest, IggyCmdTestCase};
use assert_cmd::assert::Assert;
use async_trait::async_trait;
use iggy::prelude::Client;
use integration::harness::TestServerConfig;
use serial_test::parallel;
use std::sync::{Arc, Mutex};

/// More nodes than one page of the runs below holds.
const CLUSTER_NODES: usize = 3;

/// The field of the node name in a list mode row.
const NAME_COLUMN: usize = 1;

const EXECUTING: &str = "Executing get cluster members in list mode";
const REVISION_PREFIX: &str = "Revision: ";
const NEXT_PREFIX: &str = "next: ";

struct TestClusterMembersRunCmd {
    run: ListRun,
    /// The cursor that the last run printed.
    next: Arc<Mutex<Option<String>>>,
}

#[async_trait]
impl IggyCmdTestCase for TestClusterMembersRunCmd {
    async fn prepare_server_state(&mut self, _client: &dyn Client) {}

    fn get_command(&self) -> IggyCmdCommand {
        let next = self.next.lock().expect("an unpoisoned lock").clone();
        let args: Vec<String> = self
            .run
            .args
            .split(' ')
            .map(|arg| match arg {
                NEXT => next.clone().expect("the run before printed a cursor"),
                arg => arg.to_owned(),
            })
            .collect();
        IggyCmdCommand::new().args(args).with_env_credentials()
    }

    fn verify_command(&self, command_state: Assert) {
        let stdout = String::from_utf8(command_state.success().get_output().stdout.clone())
            .expect("UTF-8 output");
        let lines: Vec<&str> = stdout.lines().collect();
        let [executing, revision, rest @ ..] = lines.as_slice() else {
            panic!("{}: no header: {stdout}", self.run.args);
        };
        assert_eq!(*executing, EXECUTING, "{stdout}");
        assert!(revision.starts_with(REVISION_PREFIX), "{stdout}");
        let (rows, next) = match rest.split_last() {
            Some((last, rows)) if last.starts_with(NEXT_PREFIX) => {
                (rows, last.strip_prefix(NEXT_PREFIX))
            }
            _ => (rest, None),
        };
        let names: Vec<&str> = rows
            .iter()
            .map(|row| row.split('|').nth(NAME_COLUMN).expect("a list mode row"))
            .collect();
        assert_eq!(names, self.run.rows, "{}", self.run.args);
        assert_eq!(next.is_some(), self.run.next, "{}: {stdout}", self.run.args);
        *self.next.lock().expect("an unpoisoned lock") = next.map(str::to_owned);
    }

    async fn verify_server_state(&self, _client: &dyn Client) {}
}

#[tokio::test]
#[parallel]
pub async fn should_print_pages() {
    let mut iggy_cmd_test = IggyCmdTest::with_cluster(TestServerConfig::default(), CLUSTER_NODES);
    iggy_cmd_test.setup().await;
    let cursor = Arc::new(Mutex::new(None));
    for run in [
        ListRun::new("cluster members -l list --limit 1", &["node-0"], true),
        ListRun::new(
            "cluster members -l list --after {next}",
            &["node-1", "node-2"],
            false,
        ),
        ListRun::new(
            "cluster members -l list --desc --limit 2",
            &["node-2", "node-1"],
            true,
        ),
    ] {
        iggy_cmd_test
            .execute_test(TestClusterMembersRunCmd {
                run,
                next: Arc::clone(&cursor),
            })
            .await;
    }
}
