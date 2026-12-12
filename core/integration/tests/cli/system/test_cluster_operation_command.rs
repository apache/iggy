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
use iggy::prelude::{Client, ClusterOperationSelector, ClusterOperationState, PageQuery};
use iggy_cli::commands::binary_cluster::admit_cluster_node::JOIN_SECRET_ENV;
use integration::harness::{TestServerConfig, resolve_config_paths};
use serial_test::parallel;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

const CLUSTER_NODES: usize = 3;
const SHARED_SECRET: &str = "cli-membership-test-secret-0123456789abcdef";
const NODE_NAME: &str = "joiner";
const NODE_IP: &str = "10.250.0.10";
const REPLICA_PORT: &str = "8091";
const SECRET_PREFIX: &str = "Join secret: ";
const RETRY_PREFIX: &str = "Repeat a lost request with --request-id ";
const RETRY_SUFFIX: &str = " and the printed join secret in --secret or IGGY_CLUSTER_JOIN_SECRET";

/// One CLI run of an admission's life, in the order the test runs them.
#[derive(Debug, Clone, Copy)]
enum Step {
    Admit,
    Read(ClusterOperationState),
    Cancel,
    RepeatCancel,
    /// The first admit again, which the cluster answers from its request record.
    RepeatAdmit,
    /// A cancel with a new request id, which the cancelled operation refuses.
    RefusedCancel {
        quiet: bool,
    },
}

/// What the earlier runs printed or committed.
#[derive(Debug, Default)]
struct Recorded {
    admission: Option<Admitted>,
    cancel_request_id: Option<String>,
    revision_after_cancel: Option<u64>,
}

#[derive(Debug, Clone)]
struct Admitted {
    secret: String,
    request_id: String,
    expires_at: String,
    slot: String,
    operation_id: u64,
}

struct TestClusterOperationCmd {
    step: Step,
    recorded: Arc<Mutex<Recorded>>,
}

impl TestClusterOperationCmd {
    fn admitted(&self) -> Admitted {
        self.recorded
            .lock()
            .expect("an unpoisoned lock")
            .admission
            .clone()
            .expect("the admit run came first")
    }

    fn cancel_request_id(&self) -> String {
        self.recorded
            .lock()
            .expect("an unpoisoned lock")
            .cancel_request_id
            .clone()
            .expect("the cancel run came first")
    }

    /// The admission, after checking that a later run never prints its secret.
    fn admitted_without_secret(&self, stdout: &str, stderr: &str) -> Admitted {
        let admitted = self.admitted();
        assert!(
            !stdout.contains(&admitted.secret) && !stderr.contains(&admitted.secret),
            "the join secret leaked: {stdout}{stderr}"
        );
        admitted
    }

    fn record_admission(&self, stdout: &str) {
        let lines: Vec<&str> = stdout.lines().collect();
        let [executing, secret, retry, admitted] = lines.as_slice() else {
            panic!("unexpected admit output: {stdout}");
        };
        assert_eq!(
            *executing,
            format!("Executing admit cluster node: {NODE_NAME} at {NODE_IP} port {REPLICA_PORT}")
        );
        let (request_id, expires_at) = retry
            .strip_prefix(RETRY_PREFIX)
            .and_then(|rest| rest.strip_suffix(RETRY_SUFFIX))
            .and_then(|rest| rest.split_once(" --expires-at "))
            .unwrap_or_else(|| panic!("unexpected retry line: {stdout}"));
        let (slot, operation_id) = admitted
            .strip_prefix(&format!("Node {NODE_NAME} admitted in slot "))
            .and_then(|rest| rest.split_once(" by operation "))
            .expect("the admitted line");
        self.recorded.lock().expect("an unpoisoned lock").admission = Some(Admitted {
            secret: secret
                .strip_prefix(SECRET_PREFIX)
                .expect("the secret line")
                .to_owned(),
            request_id: request_id.to_owned(),
            expires_at: expires_at.to_owned(),
            slot: slot.to_owned(),
            operation_id: operation_id.parse().expect("a new operation id"),
        });
    }

    const fn expected_state(&self) -> ClusterOperationState {
        match self.step {
            Step::Admit => ClusterOperationState::Pending,
            Step::Read(state) => state,
            Step::Cancel | Step::RepeatCancel | Step::RepeatAdmit | Step::RefusedCancel { .. } => {
                ClusterOperationState::Cancelled
            }
        }
    }

    /// A refused cancel still printed its request id, which differs from the
    /// cancel that committed.
    fn verify_refused_cancel(&self, stdout: &str, stderr: &str, quiet: bool) {
        let operation_id = self.admitted_without_secret(stdout, stderr).operation_id;
        let executing = if quiet {
            String::new()
        } else {
            format!("Executing cancel cluster operation {operation_id}\n")
        };
        let request_id = stdout
            .strip_prefix(&format!("{executing}{RETRY_PREFIX}"))
            .and_then(|rest| rest.strip_suffix('\n'))
            .unwrap_or_else(|| panic!("unexpected refused cancel output: {stdout}"));
        assert!(
            request_id.len() == 32 && request_id.bytes().all(|byte| byte.is_ascii_hexdigit()),
            "{stdout}"
        );
        assert_ne!(request_id, self.cancel_request_id());
        assert!(
            stderr.contains(&format!(
                "Problem cancelling cluster operation {operation_id}"
            )),
            "{stderr}"
        );
    }
}

#[async_trait]
impl IggyCmdTestCase for TestClusterOperationCmd {
    async fn prepare_server_state(&mut self, _client: &dyn Client) {}

    fn get_command(&self) -> IggyCmdCommand {
        let command = IggyCmdCommand::new().arg("cluster");
        let command = match self.step {
            Step::Admit => command
                .env(JOIN_SECRET_ENV, "unused-on-fresh-admission")
                .arg("admit")
                .arg(NODE_NAME)
                .arg(NODE_IP)
                .arg(REPLICA_PORT),
            Step::Read(_) => command
                .arg("operation")
                .arg("--operation-id")
                .arg(self.admitted().operation_id.to_string()),
            Step::Cancel => command
                .arg("cancel")
                .arg(self.admitted().operation_id.to_string()),
            Step::RepeatCancel => command
                .arg("cancel")
                .arg(self.admitted().operation_id.to_string())
                .arg("--request-id")
                .arg(self.cancel_request_id()),
            Step::RepeatAdmit => {
                let admitted = self.admitted();
                command
                    .arg("admit")
                    .arg(NODE_NAME)
                    .arg(NODE_IP)
                    .arg(REPLICA_PORT)
                    .arg("--request-id")
                    .arg(admitted.request_id)
                    .env(JOIN_SECRET_ENV, admitted.secret)
                    .arg("--expires-at")
                    .arg(admitted.expires_at)
            }
            Step::RefusedCancel { quiet } => {
                let command = command
                    .arg("cancel")
                    .arg(self.admitted().operation_id.to_string());
                if quiet {
                    command.opt("--quiet")
                } else {
                    command
                }
            }
        };
        command.with_env_credentials()
    }

    fn verify_command(&self, command_state: Assert) {
        let command_state = match self.step {
            Step::RefusedCancel { .. } => command_state.failure(),
            Step::Admit | Step::Read(_) | Step::Cancel | Step::RepeatCancel | Step::RepeatAdmit => {
                command_state.success()
            }
        };
        let output = command_state.get_output().clone();
        let stdout = String::from_utf8(output.stdout).expect("UTF-8 stdout");
        let stderr = String::from_utf8(output.stderr).expect("UTF-8 stderr");
        match self.step {
            Step::Admit => self.record_admission(&stdout),
            Step::Read(state) => {
                let admitted = self.admitted_without_secret(&stdout, &stderr);
                let operation_id = admitted.operation_id;
                let lines: Vec<&str> = stdout.lines().collect();
                assert_eq!(
                    lines.first().copied(),
                    Some(format!("Executing get cluster operation: {operation_id}").as_str())
                );
                let operation = lines.get(1).copied().unwrap_or_default();
                assert!(
                    operation.starts_with(&format!(
                        "Operation {operation_id} (admission) of node {}: {state}, ",
                        admitted.slot
                    )),
                    "{stdout}"
                );
            }
            Step::Cancel => {
                let operation_id = self.admitted_without_secret(&stdout, &stderr).operation_id;
                let request_id = stdout
                    .lines()
                    .find_map(|line| line.strip_prefix(RETRY_PREFIX))
                    .expect("the request id line")
                    .to_owned();
                assert_eq!(
                    stdout,
                    format!(
                        "Executing cancel cluster operation {operation_id}\n\
                         {RETRY_PREFIX}{request_id}\n\
                         Cluster admission {operation_id} cancelled\n"
                    )
                );
                self.recorded
                    .lock()
                    .expect("an unpoisoned lock")
                    .cancel_request_id = Some(request_id);
            }
            Step::RepeatCancel => {
                let operation_id = self.admitted_without_secret(&stdout, &stderr).operation_id;
                assert_eq!(
                    stdout,
                    format!(
                        "Executing cancel cluster operation {operation_id}\n\
                         {RETRY_PREFIX}{}\n\
                         Cluster admission {operation_id} cancelled, cancelled before\n",
                        self.cancel_request_id()
                    )
                );
            }
            Step::RepeatAdmit => {
                let admitted = self.admitted();
                assert_eq!(
                    stdout,
                    format!(
                        "Executing admit cluster node: {NODE_NAME} at {NODE_IP} port {REPLICA_PORT}\n\
                         {RETRY_PREFIX}{} --expires-at {}{RETRY_SUFFIX}\n\
                         Node {NODE_NAME} admitted in slot {} by operation {} before, now cancelled\n",
                        admitted.request_id,
                        admitted.expires_at,
                        admitted.slot,
                        admitted.operation_id
                    )
                );
            }
            Step::RefusedCancel { quiet } => self.verify_refused_cancel(&stdout, &stderr, quiet),
        }
    }

    async fn verify_server_state(&self, client: &dyn Client) {
        let operation_id = self.admitted().operation_id;
        let operation = client
            .get_cluster_operation(
                ClusterOperationSelector::Operation(operation_id),
                &PageQuery::default(),
            )
            .await
            .expect("the operation read");
        assert_eq!(operation.state, self.expected_state());
        let mut recorded = self.recorded.lock().expect("an unpoisoned lock");
        match self.step {
            Step::Cancel => recorded.revision_after_cancel = Some(operation.revision),
            Step::RepeatCancel | Step::RepeatAdmit | Step::RefusedCancel { .. } => assert_eq!(
                Some(operation.revision),
                recorded.revision_after_cancel,
                "a repeated admit or cancel and a refused cancel change nothing"
            ),
            Step::Admit | Step::Read(_) => {}
        }
    }
}

#[tokio::test]
#[parallel]
pub async fn should_read_and_cancel_an_admission() {
    let mut iggy_cmd_test = IggyCmdTest::with_cluster(replica_auth_server(), CLUSTER_NODES);
    iggy_cmd_test.setup().await;
    let recorded = Arc::new(Mutex::new(Recorded::default()));
    for step in [
        Step::Admit,
        Step::Read(ClusterOperationState::Pending),
        Step::Cancel,
        Step::Read(ClusterOperationState::Cancelled),
        Step::RepeatCancel,
        Step::RepeatAdmit,
        Step::RefusedCancel { quiet: false },
        Step::RefusedCancel { quiet: true },
    ] {
        iggy_cmd_test
            .execute_test(TestClusterOperationCmd {
                step,
                recorded: Arc::clone(&recorded),
            })
            .await;
    }
}

/// Replica authentication on, as an admission needs it.
fn replica_auth_server() -> TestServerConfig {
    let overrides = HashMap::from([
        ("sharding.cpu_allocation".to_owned(), "0..1".to_owned()),
        ("cluster.auth.enabled".to_owned(), "true".to_owned()),
        (
            "cluster.auth.shared_secret".to_owned(),
            SHARED_SECRET.to_owned(),
        ),
    ]);
    TestServerConfig::builder()
        .extra_envs(resolve_config_paths(&overrides).expect("known config paths"))
        .build()
}
