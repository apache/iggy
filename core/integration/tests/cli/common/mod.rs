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

pub(crate) mod command;
pub(crate) mod help;
pub(crate) mod json_output;
pub(crate) mod keyring;
pub(crate) mod list_runs;
pub(crate) use crate::cli::common::command::IggyCmdCommand;
pub(crate) use crate::cli::common::help::{CLAP_INDENT, TestHelpCmd, USAGE_PREFIX};
pub(crate) use crate::cli::common::keyring::clear_session_entry;
#[cfg(not(any(target_os = "macos", target_env = "musl")))]
pub(crate) use crate::cli::common::keyring::ensure_keyring_store;
use assert_cmd::assert::{Assert, OutputAssertExt};
use async_trait::async_trait;
use iggy::prelude::Client;
use integration::harness::{
    ServerHandle, TestBinary, TestHarness, TestHarnessBuilder, TestServerConfig,
    backup_commit_budget, cargo_bin_path,
};
use std::fmt::{Display, Formatter, Result};
use std::io::Write;
use std::process::{Command, Stdio};
use std::time::Duration;

/// The ID that the command printed right after `prefix`, as in "... and ID: 3 created".
pub(crate) fn printed_id(command_state: &Assert, prefix: &str) -> u32 {
    let stdout = std::str::from_utf8(&command_state.get_output().stdout)
        .expect("CLI output should be UTF-8");
    stdout
        .lines()
        .find_map(|line| {
            let rest = line.strip_prefix(prefix)?;
            let end = rest
                .find(|c: char| !c.is_ascii_digit())
                .unwrap_or(rest.len());
            rest[..end].parse().ok()
        })
        .expect("CLI should print the ID")
}

pub(crate) enum TestIdentifier {
    Numeric,
    Named,
}

pub(crate) type TestStreamId = TestIdentifier;

pub(crate) type TestTopicId = TestIdentifier;

pub(crate) type TestUserId = TestIdentifier;

pub(crate) type TestConsumerGroupId = TestIdentifier;

pub(crate) type TestConsumerId = TestIdentifier;

pub(crate) enum OutputFormat {
    Default,
    List,
    Table,
}

impl Display for OutputFormat {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        match self {
            Self::Default => write!(f, "table"),
            Self::List => write!(f, "list"),
            Self::Table => write!(f, "table"),
        }
    }
}

impl OutputFormat {
    pub(crate) fn to_args(&self) -> Vec<&str> {
        match self {
            Self::Default => vec![],
            Self::List => vec!["--list-mode", "list"],
            Self::Table => vec!["--list-mode", "table"],
        }
    }
}

#[async_trait]
pub(crate) trait IggyCmdTestCase {
    async fn prepare_server_state(&mut self, client: &dyn Client);
    fn get_command(&self) -> IggyCmdCommand;
    fn provide_stdin_input(&self) -> Option<Vec<String>> {
        None
    }
    fn verify_command(&self, command_state: Assert);
    async fn verify_server_state(&self, client: &dyn Client);
    fn protocol(&self, server: &ServerHandle) -> Vec<String> {
        vec![
            "--tcp-server-address".into(),
            server.raw_tcp_addr().unwrap(),
        ]
    }
}

/// Runs the wrapped test case with `--transport ws` against the server's WebSocket address.
pub(crate) struct OverWebSocket<T>(pub(crate) T);

#[async_trait]
impl<T: IggyCmdTestCase + Send + Sync> IggyCmdTestCase for OverWebSocket<T> {
    async fn prepare_server_state(&mut self, client: &dyn Client) {
        self.0.prepare_server_state(client).await;
    }

    fn get_command(&self) -> IggyCmdCommand {
        self.0.get_command().opts(vec!["--transport", "ws"])
    }

    fn provide_stdin_input(&self) -> Option<Vec<String>> {
        self.0.provide_stdin_input()
    }

    fn verify_command(&self, command_state: Assert) {
        self.0.verify_command(command_state);
    }

    async fn verify_server_state(&self, client: &dyn Client) {
        self.0.verify_server_state(client).await;
    }

    fn protocol(&self, server: &ServerHandle) -> Vec<String> {
        vec![
            "--websocket-server-address".into(),
            server.websocket_addr().unwrap().to_string(),
        ]
    }
}

pub(crate) struct IggyCmdTest {
    harness: TestHarness,
    start_server: bool,
}

impl IggyCmdTest {
    pub(crate) fn new(start_server: bool) -> Self {
        let harness = TestHarnessBuilder::default()
            .server(TestServerConfig::default())
            .build()
            .unwrap();

        Self {
            harness,
            start_server,
        }
    }

    pub(crate) fn with_server(config: TestServerConfig) -> Self {
        let harness = TestHarnessBuilder::default()
            .server(config)
            .build()
            .unwrap();

        Self {
            harness,
            start_server: true,
        }
    }

    /// A cluster of `count` nodes whatever `IGGY_TEST_CLUSTER_NODES` says.
    pub(crate) fn with_cluster(config: TestServerConfig, count: usize) -> Self {
        let harness = TestHarnessBuilder::default()
            .server(config)
            .cluster_nodes(count)
            .build()
            .unwrap();

        Self {
            harness,
            start_server: true,
        }
    }

    pub(crate) fn help_message() -> Self {
        Self::new(false)
    }

    pub(crate) async fn setup(&mut self) {
        if self.start_server && !self.harness.server().is_running() {
            self.harness
                .start()
                .await
                .expect("Failed to start test harness");
        }
        self.clear_session_keyring();
    }

    /// See [`backup_commit_budget`]. Needs the servers that [`Self::setup`] starts.
    pub(crate) fn backup_commit_budget(&self) -> Duration {
        backup_commit_budget(&self.harness)
    }

    /// Drop any CLI session token the OS keyring holds for this server's
    /// addresses.
    ///
    /// The CLI keys a stored session by server address, the harness recycles its
    /// port slots, and nothing scopes a keyring to one test run. An entry left
    /// behind therefore reaches the next test on that address, which then
    /// replays a token the server it reaches never issued.
    ///
    /// Both sides: on setup the leftover may predate this process, on teardown
    /// so a real keyring is not polluted in the first place.
    fn clear_session_keyring(&self) {
        let server = self.harness.server();
        for address in [
            server.tcp_addr(),
            server.quic_addr(),
            server.http_addr(),
            server.websocket_addr(),
        ]
        .into_iter()
        .flatten()
        {
            clear_session_entry(address);
        }
    }

    pub(crate) async fn execute_test(&mut self, mut test_case: impl IggyCmdTestCase) {
        // Make sure server is started
        assert!(
            self.harness.server().is_running(),
            "Server is not running, make sure it has been started with IggyCmdTest::setup()"
        );

        let client = self
            .harness
            .tcp_root_client()
            .await
            .expect("Failed to create TCP root client");

        // Prepare iggy server state before test
        test_case.prepare_server_state(&client).await;
        // Get iggy tool
        let mut command = Command::new(cargo_bin_path("iggy").unwrap());
        // Get command line arguments and environment variables from test case and execute command
        let command_args = test_case.get_command();
        // Clear any IGGY_TOKEN inherited from the test process before the
        // case's environment is applied: the token takes precedence over
        // username/password, so an ambient value would override the
        // credentials a case sets up. A case exercising token auth sets
        // its own value in its environment.
        command.env("IGGY_TOKEN", "");
        // Set environment variables for the command
        command.envs(command_args.get_env());
        // Set a fixed terminal width for consistent help output formatting
        command.env("COLUMNS", "500");
        // Set server address for the command - it's randomized for each test
        command.args(test_case.protocol(self.harness.server()));
        // Set COLUMNS environment variable to 200 to avoid truncation of output
        command.env("COLUMNS", "200");

        // Print used environment variables and command with all arguments.
        // By default, it will not be visible but once test is executed with
        // --nocapture flag, it will be visible.
        println!(
            "Running: {} {} {}",
            command
                .get_envs()
                .map(|k| format!(
                    "{}={}",
                    k.0.to_str().unwrap(),
                    k.1.unwrap().to_str().unwrap()
                ))
                .collect::<Vec<String>>()
                .join(" "),
            command.get_program().to_str().unwrap(),
            command_args.get_opts_and_args().join(" ")
        );

        let command = command.args(command_args.get_opts_and_args());
        let assert = if let Some(stdin_input) = test_case.provide_stdin_input() {
            let mut child = command
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .spawn()
                .expect("Failed to spawn child process");

            let mut stdin = child.stdin.take().expect("Failed to open stdin");
            std::thread::spawn(move || {
                stdin_input.into_iter().for_each(|line| {
                    stdin
                        .write_all(format!("{line}\n").as_bytes())
                        .unwrap_or_else(|_| panic!("Failed to write to stdin \"{line}\"",))
                });
            });

            child
                .wait_with_output()
                .expect("Failed to read stdout")
                .assert()
        } else {
            // Execute test command
            command.assert()
        };

        // Verify command output, exit code, etc in the test (if needed)
        test_case.verify_command(assert);
        // Verify iggy server state after the test
        test_case.verify_server_state(&client).await;
    }

    pub(crate) async fn execute_test_for_help_command(&mut self, test_case: TestHelpCmd) {
        // Get iggy tool
        let mut command = Command::new(cargo_bin_path("iggy").unwrap());
        // Get command line arguments and environment variables from test case and execute command
        let command_args = test_case.get_command();
        // Clear any IGGY_TOKEN inherited from the test process before the
        // case's environment is applied: the token takes precedence over
        // username/password, so an ambient value would override the
        // credentials a case sets up.
        command.env("IGGY_TOKEN", "");
        // Set environment variables for the command
        command.envs(command_args.get_env());
        // Set COLUMNS environment variable to 200 to avoid truncation of output
        command.env("COLUMNS", "200");

        // Print used environment variables and command with all arguments.
        // By default, it will not be visible but once test is executed with
        // --nocapture flag, it will be visible.
        println!(
            "Running: {} {} {}",
            command
                .get_envs()
                .map(|k| format!(
                    "{}={}",
                    k.0.to_str().unwrap(),
                    k.1.unwrap().to_str().unwrap()
                ))
                .collect::<Vec<String>>()
                .join(" "),
            command.get_program().to_str().unwrap(),
            command_args.get_opts_and_args().join(" ")
        );

        // Execute test command

        let assert = command.args(command_args.get_opts_and_args()).assert();
        // Verify command output, exit code, etc in the test (if needed)
        test_case.verify_command(assert);
    }

    #[cfg(not(target_os = "macos"))]
    pub(crate) fn get_tcp_server_address(&self) -> Option<String> {
        self.harness.server().raw_tcp_addr()
    }

    #[cfg(not(target_os = "macos"))]
    pub(crate) fn get_websocket_server_address(&self) -> Option<String> {
        self.harness
            .server()
            .websocket_addr()
            .map(|addr| addr.to_string())
    }
}

impl Default for IggyCmdTest {
    fn default() -> Self {
        Self::new(true)
    }
}

impl Drop for IggyCmdTest {
    fn drop(&mut self) {
        self.clear_session_keyring();
    }
}
