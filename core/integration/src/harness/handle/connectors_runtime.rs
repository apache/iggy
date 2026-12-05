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

//! Starts the `iggy-connectors` binary next to a test server.
//!
//! No test in this repository uses this module. The connector tests live in
//! apache/iggy-connectors and reach it through a git dependency on this
//! crate, so it is not dead code.

use super::common;
use crate::harness::config::ConnectorsRuntimeConfig;
use crate::harness::context::TestContext;
use crate::harness::error::TestBinaryError;
use crate::harness::port_reserver::SinglePortReserver;
use crate::harness::traits::{IggyServerDependent, TestBinary};
use configs::CONNECTORS_CONFIG_PATH_ENV;
use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::time::sleep;

const TEST_VERBOSITY_ENV_VAR: &str = "IGGY_TEST_VERBOSE";
const HEALTH_PROBE_TIMEOUT: Duration = Duration::from_secs(2);
const HEALTH_CHECK_BUDGET: Duration = Duration::from_secs(20);

/// An `iggy-connectors` process for one iggy-server. Drop stops it and frees
/// its port.
pub struct ConnectorsRuntimeHandle {
    server_id: u32,
    config: ConnectorsRuntimeConfig,
    context: Arc<TestContext>,
    envs: HashMap<String, String>,
    child_handle: Option<Child>,
    server_address: SocketAddr,
    iggy_address: Option<SocketAddr>,
    iggy_connection_options: Option<String>,
    stdout_path: Option<PathBuf>,
    stderr_path: Option<PathBuf>,
    _port_reserver: SinglePortReserver,
}

impl std::fmt::Debug for ConnectorsRuntimeHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectorsRuntimeHandle")
            .field("server_address", &self.server_address)
            .field("iggy_address", &self.iggy_address)
            .field("is_running", &self.child_handle.is_some())
            .finish_non_exhaustive()
    }
}

impl ConnectorsRuntimeHandle {
    /// The address of the runtime's HTTP API, reserved at construction.
    #[must_use]
    pub const fn http_address(&self) -> SocketAddr {
        self.server_address
    }

    /// The base URL of the runtime's HTTP API, without a trailing slash.
    #[must_use]
    pub fn http_url(&self) -> String {
        format!(
            "http://{}:{}",
            self.server_address.ip(),
            self.server_address.port()
        )
    }

    /// The state directory of the runtime, passed as
    /// `IGGY_CONNECTORS_STATE_PATH`.
    #[must_use]
    pub fn state_path(&self) -> PathBuf {
        self.context.connectors_runtime_state_path(self.server_id)
    }

    /// The captured stdout and stderr of the process, or a placeholder for a
    /// stream that has no readable log file.
    #[must_use]
    pub fn collect_logs(&self) -> (String, String) {
        common::collect_logs(&self.stdout_path, &self.stderr_path)
    }

    /// Query options that the next start appends to the iggy-server address
    /// after a `?`.
    pub fn set_iggy_connection_options(&mut self, options: impl Into<String>) {
        self.iggy_connection_options = Some(options.into());
    }

    /// Removes the options of [`Self::set_iggy_connection_options`] for the
    /// next start.
    pub fn clear_iggy_connection_options(&mut self) {
        self.iggy_connection_options = None;
    }

    /// Kills the runtime with SIGKILL, so that no flush or offset store of a graceful stop
    /// runs. Start it again with [`TestBinary::start`] and [`IggyServerDependent::wait_ready`].
    ///
    /// # Errors
    ///
    /// [`TestBinaryError::Io`] when the kill or the wait for the exit fails.
    pub fn kill(&mut self) -> Result<(), TestBinaryError> {
        let Some(mut child) = self.child_handle.take() else {
            return Ok(());
        };
        child.kill()?;
        child.wait()?;
        Ok(())
    }

    fn build_envs(&mut self) {
        let state_path = self.context.connectors_runtime_state_path(self.server_id);
        self.envs.insert(
            "IGGY_CONNECTORS_STATE_PATH".to_string(),
            state_path.display().to_string(),
        );
        self.envs.insert(
            "IGGY_CONNECTORS_HTTP_ADDRESS".to_string(),
            self.server_address.to_string(),
        );

        if let Some(addr) = self.iggy_address {
            let address = self
                .iggy_connection_options
                .as_ref()
                .map_or_else(|| addr.to_string(), |options| format!("{addr}?{options}"));
            self.envs
                .insert("IGGY_CONNECTORS_IGGY_ADDRESS".to_string(), address);
        }

        if let Some(ref config_path) = self.config.config_path {
            self.envs.insert(
                CONNECTORS_CONFIG_PATH_ENV.to_string(),
                config_path.display().to_string(),
            );
        }

        for (k, v) in &self.config.extra_envs {
            self.envs.insert(k.clone(), v.clone());
        }
    }
}

impl ConnectorsRuntimeHandle {
    /// A handle that is not started, with the id `server_id` in its log and
    /// state paths. It reserves a free loopback port for the HTTP API.
    ///
    /// # Panics
    ///
    /// When no port can be reserved.
    #[must_use]
    pub fn with_server_id(
        config: ConnectorsRuntimeConfig,
        context: Arc<TestContext>,
        server_id: u32,
    ) -> Self {
        let reserver =
            SinglePortReserver::new().expect("Failed to reserve port for connectors runtime");
        let server_address = reserver.address();

        Self {
            server_id,
            config,
            context,
            envs: HashMap::new(),
            child_handle: None,
            server_address,
            iggy_address: None,
            iggy_connection_options: None,
            stdout_path: None,
            stderr_path: None,
            _port_reserver: reserver,
        }
    }
}

impl TestBinary for ConnectorsRuntimeHandle {
    type Config = ConnectorsRuntimeConfig;

    fn with_config(config: Self::Config, context: Arc<TestContext>) -> Self {
        Self::with_server_id(config, context, 0)
    }

    fn start(&mut self) -> Result<(), TestBinaryError> {
        self.build_envs();

        let mut command = if let Some(ref path) = self.config.executable_path {
            Command::new(path)
        } else {
            common::cargo_bin_command("iggy-connectors")?
        };

        command.envs(&self.envs);
        #[cfg(target_os = "linux")]
        super::umask::inherit(&mut command);

        let verbose = std::env::var(TEST_VERBOSITY_ENV_VAR).is_ok()
            || self.envs.contains_key(TEST_VERBOSITY_ENV_VAR);

        if verbose {
            command.stdout(Stdio::inherit());
            command.stderr(Stdio::inherit());
        } else {
            let stdout_path = self.context.connectors_runtime_stdout_path(self.server_id);
            let stderr_path = self.context.connectors_runtime_stderr_path(self.server_id);

            // Appended, so that a start after a kill keeps the logs of the killed run.
            let stdout_file =
                append_to(&stdout_path).map_err(|e| TestBinaryError::FileSystemError {
                    path: stdout_path.clone(),
                    source: e,
                })?;
            let stderr_file =
                append_to(&stderr_path).map_err(|e| TestBinaryError::FileSystemError {
                    path: stderr_path.clone(),
                    source: e,
                })?;

            command.stdout(stdout_file);
            command.stderr(stderr_file);

            self.stdout_path = Some(fs::canonicalize(&stdout_path)?);
            self.stderr_path = Some(fs::canonicalize(&stderr_path)?);
        }

        let child = command.spawn().map_err(|e| TestBinaryError::ProcessSpawn {
            binary: "iggy-connectors".to_string(),
            source: e,
        })?;
        self.child_handle = Some(child);

        Ok(())
    }

    fn stop(&mut self) -> Result<(), TestBinaryError> {
        if let Some(child) = self.child_handle.take() {
            let child = common::graceful_kill(child).child;

            if let Ok(output) = child.wait_with_output() {
                let stderr = String::from_utf8_lossy(&output.stderr);
                let stdout = String::from_utf8_lossy(&output.stdout);

                if let Some(path) = self.stderr_path.as_ref()
                    && let Ok(mut f) = OpenOptions::new().append(true).create(true).open(path)
                {
                    let _ = f.write_all(stderr.as_bytes());
                }

                if let Some(path) = self.stdout_path.as_ref()
                    && let Ok(mut f) = OpenOptions::new().append(true).create(true).open(path)
                {
                    let _ = f.write_all(stdout.as_bytes());
                }
            }
        }

        Ok(())
    }

    fn is_running(&self) -> bool {
        self.pid().is_some_and(common::is_process_alive)
    }

    fn assert_running(&self) {
        if let Some(pid) = self.pid().filter(|&p| !common::is_process_alive(p)) {
            let (stdout, stderr) = self.collect_logs();
            panic!(
                "Connector runtime (pid {pid}) has crashed\n\n\
                 === STDOUT ===\n{stdout}\n\n\
                 === STDERR ===\n{stderr}"
            );
        }
    }

    fn pid(&self) -> Option<u32> {
        self.child_handle.as_ref().map(Child::id)
    }
}

impl IggyServerDependent for ConnectorsRuntimeHandle {
    fn set_iggy_address(&mut self, addr: SocketAddr) {
        self.iggy_address = Some(addr);
    }

    async fn wait_ready(&mut self) -> Result<(), TestBinaryError> {
        let health_url = format!("{}/health", self.http_url());
        let client = reqwest::Client::builder()
            .timeout(HEALTH_PROBE_TIMEOUT)
            .build()
            .map_err(|error| TestBinaryError::InvalidState {
                message: format!("Failed to build connectors health client: {error}"),
            })?;

        let deadline = Instant::now() + HEALTH_CHECK_BUDGET;
        let mut retries = 0u32;

        loop {
            if let Some(pid) = self.pid()
                && !common::is_process_alive(pid)
            {
                let (stdout, stderr) = self.collect_logs();
                return Err(TestBinaryError::ProcessCrashed {
                    binary: "iggy-connectors".to_string(),
                    exit_code: None,
                    stdout,
                    stderr,
                });
            }

            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(TestBinaryError::HealthCheckFailed {
                    binary: "iggy-connectors".to_string(),
                    address: health_url,
                    retries,
                });
            }

            match client.get(&health_url).send().await {
                Ok(response) if response.status().is_success() => return Ok(()),
                Ok(_) | Err(_) => {
                    retries += 1;
                    if Instant::now() >= deadline {
                        return Err(TestBinaryError::HealthCheckFailed {
                            binary: "iggy-connectors".to_string(),
                            address: health_url,
                            retries,
                        });
                    }
                    sleep(Duration::from_millis(
                        common::DEFAULT_HEALTH_CHECK_INTERVAL_MS,
                    ))
                    .await;
                }
            }
        }
    }
}

impl Drop for ConnectorsRuntimeHandle {
    fn drop(&mut self) {
        // Reap the child before `_port_reserver` drops: `Child::drop` detaches
        // without waiting, so the freed slot could be reused while this runtime
        // still holds its ports.
        let _ = self.stop();
        common::dump_logs_on_panic("Iggy connectors", &self.stdout_path, &self.stderr_path);
    }
}

fn append_to(path: &std::path::Path) -> std::io::Result<File> {
    OpenOptions::new().create(true).append(true).open(path)
}
