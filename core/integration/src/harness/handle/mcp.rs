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

use super::common;
use crate::harness::config::McpConfig;
use crate::harness::context::TestContext;
use crate::harness::error::TestBinaryError;
use crate::harness::port_reserver::SinglePortReserver;
use crate::harness::traits::{IggyServerDependent, TestBinary};
use rmcp::{
    RoleClient, ServiceExt,
    model::{ClientCapabilities, ClientConfig, Implementation, InitializeRequestParams},
    service::RunningService,
    transport::StreamableHttpClientTransport,
};
use std::collections::HashMap;
use std::fs::{self, File};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::sleep;

const TEST_VERBOSITY_ENV_VAR: &str = "IGGY_TEST_VERBOSE";
const MCP_HEALTH_CHECK_RETRIES: u32 = common::DEFAULT_HEALTH_CHECK_RETRIES * 3;

/// An MCP client session over streamable HTTP, from
/// [`McpHandle::create_client`].
pub type McpClient = RunningService<RoleClient, InitializeRequestParams>;

/// An `iggy-mcp` process that serves MCP over HTTP for one iggy-server. Drop
/// stops it and frees its port.
pub struct McpHandle {
    server_id: u32,
    config: McpConfig,
    context: Arc<TestContext>,
    envs: HashMap<String, String>,
    child_handle: Option<Child>,
    server_address: SocketAddr,
    iggy_address: Option<SocketAddr>,
    stdout_path: Option<PathBuf>,
    stderr_path: Option<PathBuf>,
    _port_reserver: SinglePortReserver,
}

impl std::fmt::Debug for McpHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("McpHandle")
            .field("server_address", &self.server_address)
            .field("iggy_address", &self.iggy_address)
            .field("is_running", &self.child_handle.is_some())
            .finish_non_exhaustive()
    }
}

impl McpHandle {
    /// The address of the HTTP listener, reserved at construction.
    #[must_use]
    pub const fn http_address(&self) -> SocketAddr {
        self.server_address
    }

    /// The URL of the MCP endpoint: [`Self::http_address`] and
    /// [`McpConfig::http_path`].
    #[must_use]
    pub fn mcp_url(&self) -> String {
        format!(
            "http://{}:{}{}",
            self.server_address.ip(),
            self.server_address.port(),
            self.config.http_path
        )
    }

    /// Opens an MCP session to [`Self::mcp_url`].
    ///
    /// # Errors
    ///
    /// [`TestBinaryError::ClientCreation`] when the MCP handshake fails.
    pub async fn create_client(&self) -> Result<McpClient, TestBinaryError> {
        let mcp_url = self.mcp_url();
        let transport = StreamableHttpClientTransport::from_uri(mcp_url.clone());
        let client_info = ClientConfig::new(
            ClientCapabilities::default(),
            Implementation::new("test-mcp-client", "1.0.0"),
        );

        client_info
            .serve(transport)
            .await
            .map_err(|e| TestBinaryError::ClientCreation {
                transport: "MCP".to_string(),
                address: mcp_url,
                source: e.to_string(),
            })
    }

    /// The captured stdout and stderr of the process, or a placeholder for a
    /// stream that has no readable log file.
    #[must_use]
    pub fn collect_logs(&self) -> (String, String) {
        common::collect_logs(&self.stdout_path, &self.stderr_path)
    }

    fn build_envs(&mut self) {
        self.envs.insert(
            "IGGY_MCP_HTTP_PATH".to_string(),
            self.config.http_path.clone(),
        );
        self.envs.insert(
            "IGGY_MCP_HTTP_ADDRESS".to_string(),
            self.server_address.to_string(),
        );
        self.envs.insert(
            "IGGY_MCP_IGGY_CONSUMER".to_string(),
            self.config.consumer_name.clone(),
        );
        self.envs
            .insert("IGGY_MCP_TRANSPORT".to_string(), "http".to_string());

        if let Some(addr) = self.iggy_address {
            self.envs
                .insert("IGGY_MCP_IGGY_ADDRESS".to_string(), addr.to_string());
        }

        for (k, v) in &self.config.extra_envs {
            self.envs.insert(k.clone(), v.clone());
        }
    }
}

impl McpHandle {
    /// A handle that is not started, with the id `server_id` in its log file
    /// names. It reserves a free loopback port for its HTTP listener.
    ///
    /// # Panics
    ///
    /// When no port can be reserved.
    #[must_use]
    pub fn with_server_id(config: McpConfig, context: Arc<TestContext>, server_id: u32) -> Self {
        let reserver = SinglePortReserver::new().expect("Failed to reserve port for MCP server");
        let server_address = reserver.address();

        Self {
            server_id,
            config,
            context,
            envs: HashMap::new(),
            child_handle: None,
            server_address,
            iggy_address: None,
            stdout_path: None,
            stderr_path: None,
            _port_reserver: reserver,
        }
    }
}

impl TestBinary for McpHandle {
    type Config = McpConfig;

    fn with_config(config: Self::Config, context: Arc<TestContext>) -> Self {
        Self::with_server_id(config, context, 0)
    }

    fn start(&mut self) -> Result<(), TestBinaryError> {
        self.build_envs();

        let mut command = if let Some(ref path) = self.config.executable_path {
            Command::new(path)
        } else {
            common::cargo_bin_command("iggy-mcp")?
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
            let stdout_path = self.context.mcp_stdout_path(self.server_id);
            let stderr_path = self.context.mcp_stderr_path(self.server_id);

            let stdout_file =
                File::create(&stdout_path).map_err(|e| TestBinaryError::FileSystemError {
                    path: stdout_path.clone(),
                    source: e,
                })?;
            let stderr_file =
                File::create(&stderr_path).map_err(|e| TestBinaryError::FileSystemError {
                    path: stderr_path.clone(),
                    source: e,
                })?;

            command.stdout(stdout_file);
            command.stderr(stderr_file);

            self.stdout_path = Some(fs::canonicalize(&stdout_path)?);
            self.stderr_path = Some(fs::canonicalize(&stderr_path)?);
        }

        let child = command.spawn().map_err(|e| TestBinaryError::ProcessSpawn {
            binary: "iggy-mcp".to_string(),
            source: e,
        })?;
        self.child_handle = Some(child);

        Ok(())
    }

    fn stop(&mut self) -> Result<(), TestBinaryError> {
        if let Some(child) = self.child_handle.take() {
            let child = common::graceful_kill(child).child;
            let _ = child.wait_with_output();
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
                "MCP server (pid {pid}) has crashed\n\n\
                 === STDOUT ===\n{stdout}\n\n\
                 === STDERR ===\n{stderr}"
            );
        }
    }

    fn pid(&self) -> Option<u32> {
        self.child_handle.as_ref().map(Child::id)
    }
}

impl IggyServerDependent for McpHandle {
    fn set_iggy_address(&mut self, addr: SocketAddr) {
        self.iggy_address = Some(addr);
    }

    async fn wait_ready(&mut self) -> Result<(), TestBinaryError> {
        let http_address = format!(
            "http://{}:{}",
            self.server_address.ip(),
            self.server_address.port()
        );
        let client = reqwest::Client::new();

        for retry in 0..MCP_HEALTH_CHECK_RETRIES {
            if client.get(&http_address).send().await.is_ok() {
                return Ok(());
            }
            if retry == MCP_HEALTH_CHECK_RETRIES - 1 {
                return Err(TestBinaryError::HealthCheckFailed {
                    binary: "iggy-mcp".to_string(),
                    address: http_address,
                    retries: MCP_HEALTH_CHECK_RETRIES,
                });
            }
            sleep(Duration::from_millis(
                common::DEFAULT_HEALTH_CHECK_INTERVAL_MS,
            ))
            .await;
        }

        unreachable!()
    }
}

impl Drop for McpHandle {
    fn drop(&mut self) {
        // Reap the child before `_port_reserver` drops: `Child::drop` detaches
        // without waiting, so the freed slot could be reused while this MCP
        // server still holds its ports.
        let _ = self.stop();
        common::dump_logs_on_panic("Iggy MCP server", &self.stdout_path, &self.stderr_path);
    }
}
