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

use super::client_builder::{ClientBuilder, ServerConnection};
use super::common::{SIGTERM_TIMEOUT, cargo_bin_command};
use super::connectors_runtime::ConnectorsRuntimeHandle;
use super::mcp::McpHandle;
use crate::harness::config::{ConnectorsRuntimeConfig, McpConfig, TestServerConfig};
use crate::harness::context::TestContext;
use crate::harness::error::TestBinaryError;
use crate::harness::port_reserver::PortReserver;
use crate::harness::traits::{IggyServerDependent, Restartable, TestBinary};
use iggy::prelude::{DEFAULT_ROOT_PASSWORD, DEFAULT_ROOT_USERNAME};
use iggy_common::{IggyDuration, TransportProtocol};
use rand::RngExt as _;
use server_common::disk_io::DiskIo;
use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::net::SocketAddr;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle, available_parallelism, sleep};
use std::time::{Duration, Instant};
use toml::Value;

const SLEEP_INTERVAL_MS: u64 = 20;
const MAX_PORT_WAIT_DURATION_S: u64 = 60;
const TEST_VERBOSITY_ENV_VAR: &str = "IGGY_TEST_VERBOSE";
const FAILURE_LOG_TAIL_BYTES: u64 = 4096;
const FAILURE_LOG_TAIL_LINES: usize = 8;
/// The server truncates the dump and then writes it in one go, so a read in
/// between parses as valid TOML with sections or keys missing; readiness
/// retries on this message.
const INCOMPLETE_DUMP_MESSAGE: &str = "Failed to parse server config: the dump is incomplete";
/// The effective config the server dumps at boot, relative to its data path.
const CONFIG_DUMP_PATH: &str = "runtime/current_config.toml";

/// How the last [`TestBinary::stop`] of a running server ended.
#[derive(Debug, Clone, Copy)]
pub struct StopOutcome {
    /// `None` when the status could not be collected.
    pub exit_status: Option<ExitStatus>,
    /// The server did not exit within [`SIGTERM_TIMEOUT`] of SIGTERM and got
    /// SIGKILL, so its shutdown flush may not have run.
    pub killed_after_timeout: bool,
    /// Waiting for the process failed, so neither field above is reliable.
    pub wait_error: Option<io::ErrorKind>,
}

#[derive(Debug, Clone)]
struct ServerProtocolAddr {
    tcp: Option<SocketAddr>,
    http: Option<SocketAddr>,
    quic: Option<SocketAddr>,
    websocket: Option<SocketAddr>,
}

impl ServerProtocolAddr {
    const fn empty() -> Self {
        Self {
            tcp: None,
            http: None,
            quic: None,
            websocket: None,
        }
    }
}

/// An `iggy-server` process of a test, with its ports, data directory, logs
/// and optional MCP and connectors runtime dependents.
///
/// A watchdog thread panics when the process dies while the harness does not
/// expect it. Drop stops the process, and fails the test when the server's
/// stderr shows a panic.
pub struct ServerHandle {
    server_id: u32,
    config: TestServerConfig,
    context: Arc<TestContext>,
    envs: HashMap<String, String>,
    child_handle: Option<Child>,
    addrs: ServerProtocolAddr,
    stdout_path: Option<PathBuf>,
    stderr_path: Option<PathBuf>,
    log_incarnation: usize,
    watchdog_handle: Option<JoinHandle<()>>,
    watchdog_stop: Arc<AtomicBool>,
    generated_cert_dir: Option<PathBuf>,
    port_reserver: Option<PortReserver>,
    test_transport: Option<iggy_common::TransportProtocol>,
    mcp: Option<McpHandle>,
    connectors_runtime: Option<ConnectorsRuntimeHandle>,
    open_files_limit: Option<u64>,
    /// Arguments the next start passes after `--replica-id`.
    extra_args: Vec<String>,
    last_stop: Option<StopOutcome>,
    /// When [`ServerHandle::signal_stop`] sent SIGTERM; the next stop waits
    /// out the rest of the grace from then instead of signalling again.
    sigterm_sent_at: Option<Instant>,
}

impl std::fmt::Debug for ServerHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServerHandle")
            .field("addrs", &self.addrs)
            .field("cleanup", &self.config.cleanup)
            .field("is_running", &self.child_handle.is_some())
            .finish_non_exhaustive()
    }
}

impl ServerHandle {
    const fn default_server_binary() -> &'static str {
        "iggy-server"
    }

    fn launched_binary(&self) -> String {
        self.config
            .executable_path
            .clone()
            .unwrap_or_else(|| Self::default_server_binary().to_string())
    }

    /// The process ID while the harness holds the child handle.
    #[must_use]
    pub fn process_id(&self) -> Option<u32> {
        self.child_handle.as_ref().map(Child::id)
    }

    /// The TCP address of the server, `None` before ports are known.
    #[must_use]
    pub const fn tcp_addr(&self) -> Option<SocketAddr> {
        self.addrs.tcp
    }

    /// [`Self::tcp_addr`] as text, such as `127.0.0.1:20001`.
    #[must_use]
    pub fn raw_tcp_addr(&self) -> Option<String> {
        self.addrs.tcp.map(|addr| addr.to_string())
    }

    /// The HTTP address, `None` when HTTP is off or ports are not known yet.
    #[must_use]
    pub const fn http_addr(&self) -> Option<SocketAddr> {
        self.addrs.http
    }

    /// The QUIC address, `None` when QUIC is off or ports are not known yet.
    #[must_use]
    pub const fn quic_addr(&self) -> Option<SocketAddr> {
        self.addrs.quic
    }

    /// The WebSocket address, `None` when WebSocket is off or ports are not
    /// known yet.
    #[must_use]
    pub const fn websocket_addr(&self) -> Option<SocketAddr> {
        self.addrs.websocket
    }

    /// The data directory of the server, `server_<id>_local_data` in the test
    /// directory. The server gets it as `IGGY_PATH`.
    #[must_use]
    pub fn data_path(&self) -> PathBuf {
        self.context
            .base_dir()
            .join(format!("server_{}_local_data", self.server_id))
    }

    pub(crate) fn segment_disk_io(path: &Path) -> io::Result<DiskIo> {
        for root in path.ancestors().skip(1) {
            if root.join(CONFIG_DUMP_PATH).try_exists()? {
                return Self::disk_io(root);
            }
        }
        Ok(DiskIo::Buffered)
    }

    /// Read the mode this node actually started with. Older server fixtures
    /// have no mode in the dump and seed directories have no dump at all.
    ///
    /// # Errors
    /// Returns an error when the config dump exists but cannot be read or parsed.
    pub fn disk_io(data_path: &Path) -> io::Result<DiskIo> {
        let dump = match fs::read_to_string(data_path.join(CONFIG_DUMP_PATH)) {
            Ok(dump) => dump,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(DiskIo::Buffered),
            Err(error) => return Err(error),
        };
        let config: Value = toml::from_str(&dump).map_err(io::Error::other)?;
        config
            .get("partition")
            .and_then(|partition| partition.get("disk_io"))
            .map_or(Ok(DiskIo::Buffered), |mode| {
                mode.clone().try_into().map_err(io::Error::other)
            })
    }

    /// The `cluster.commit_busy_heartbeat_interval` the server runs with, read from
    /// the config it dumped at boot.
    ///
    /// # Errors
    ///
    /// [`TestBinaryError::InvalidState`] when the dump cannot be read or holds
    /// no valid interval.
    pub fn commit_busy_heartbeat_interval(&self) -> Result<Duration, TestBinaryError> {
        let path = self.data_path().join(CONFIG_DUMP_PATH);
        let invalid = |reason: String| TestBinaryError::InvalidState {
            message: format!("{}: {reason}", path.display()),
        };
        let dump = fs::read_to_string(&path).map_err(|error| invalid(error.to_string()))?;
        let config: Value = toml::from_str(&dump).map_err(|error| invalid(error.to_string()))?;
        let interval = config
            .get("cluster")
            .and_then(|cluster| cluster.get("commit_busy_heartbeat_interval"))
            .and_then(Value::as_str)
            .ok_or_else(|| invalid("no cluster.commit_busy_heartbeat_interval".to_string()))?;
        IggyDuration::from_str(interval)
            .map(|interval| interval.get_duration())
            .map_err(|error| {
                invalid(format!(
                    "commit_busy_heartbeat_interval {interval:?}: {error}"
                ))
            })
    }

    fn stdout_log_path(&self) -> PathBuf {
        self.context
            .base_dir()
            .join(format!("server_{}_stdout.log", self.server_id))
    }

    fn stderr_log_path(&self) -> PathBuf {
        self.context
            .base_dir()
            .join(format!("server_{}_stderr.log", self.server_id))
    }

    /// Get the TLS CA certificate path for client use.
    /// Returns Some only when TLS is configured with generated certs.
    #[must_use]
    pub fn tls_ca_cert_path(&self) -> Option<PathBuf> {
        self.generated_cert_dir
            .as_ref()
            .map(|dir| dir.join("test_cert.pem"))
    }

    /// Check if server has TLS enabled.
    #[must_use]
    pub const fn has_tls(&self) -> bool {
        self.config.tls.is_some()
    }

    /// Check if server TLS uses self-signed certificates (no CA available).
    #[must_use]
    pub fn has_self_signed_tls(&self) -> bool {
        self.config.tls.as_ref().is_some_and(|tls| tls.self_signed)
    }

    /// Add an environment variable to the server config.
    /// Must be called before starting the server.
    pub fn add_env(&mut self, key: impl Into<String>, value: impl Into<String>) {
        self.config.extra_envs.insert(key.into(), value.into());
    }

    /// Keeps the env var `key` away from the process on the next start, also
    /// when the test or the harness sets it.
    pub fn remove_env(&mut self, key: impl Into<String>) {
        self.config.removed_envs.push(key.into());
    }

    /// The value that the server config gives the environment variable `key`.
    pub fn env(&self, key: &str) -> Option<&str> {
        self.config.extra_envs.get(key).map(String::as_str)
    }

    /// Run `executable` against this stopped replica with the environment of
    /// its next launch, then `overrides` on top.
    ///
    /// Select the target build before the call, so the preflight reads the
    /// configuration that the next boot reads.
    ///
    /// # Errors
    /// Returns the process error if the candidate cannot be run.
    pub fn storage_preflight(
        &self,
        executable: &Path,
        replica_id: usize,
        overrides: &HashMap<String, String>,
    ) -> io::Result<std::process::Output> {
        let mut command = Command::new(executable);
        command
            .arg("--storage-preflight")
            .arg("--replica-id")
            .arg(replica_id.to_string())
            .env_clear()
            .envs(self.preflight_envs(overrides));
        if let Some(directory) = &self.config.current_dir {
            command.current_dir(directory);
        }
        command.output()
    }

    /// The environment [`Self::storage_preflight`] passes with `overrides`:
    /// the last launch environment, then the configured variables that the
    /// next start applies, then `overrides`, without the removed ones.
    #[must_use]
    pub fn preflight_envs(&self, overrides: &HashMap<String, String>) -> HashMap<String, String> {
        let mut envs: HashMap<String, String> = std::env::vars()
            .filter(|(key, _)| !key.starts_with("IGGY_"))
            .collect();
        envs.extend(self.envs.clone());
        envs.extend(self.config.extra_envs.clone());
        envs.insert(
            "IGGY_PATH".to_owned(),
            self.data_path().display().to_string(),
        );
        envs.extend(overrides.clone());
        for key in &self.config.removed_envs {
            let _: Option<String> = envs.remove(key);
        }
        envs
    }

    /// The captured stdout and stderr of the server, or a placeholder for a
    /// stream that has no readable log file.
    #[must_use]
    pub fn collect_logs(&self) -> (String, String) {
        super::common::collect_logs(&self.stdout_path, &self.stderr_path)
    }

    fn failure_logs(&self) -> (String, String) {
        failure_logs(
            self.stdout_path.as_deref(),
            self.stderr_path.as_deref(),
            self.config.dump_logs_on_failure,
        )
    }

    /// Generates the CA and server certificate in the shared `certs/`
    /// directory of the test when the TCP or WebSocket TLS config asks for
    /// them.
    fn prepare_tls_certificates(&mut self) -> Result<(), TestBinaryError> {
        let needs_cert_generation = self
            .config
            .tls
            .as_ref()
            .is_some_and(|tls| tls.generate_certs)
            || self
                .config
                .websocket_tls
                .as_ref()
                .is_some_and(|tls| tls.generate_certs);

        if needs_cert_generation {
            let cert_dir = self.context.base_dir().join("certs");
            fs::create_dir_all(&cert_dir).map_err(|e| TestBinaryError::FileSystemError {
                path: cert_dir.clone(),
                source: e,
            })?;
            // One keypair per test dir (vsr only): the vsr harness spawns a
            // multi-node cluster and every node's `start()` runs this block
            // against the SHARED `certs/` dir. Regenerating would overwrite the
            // PEM with a fresh keypair -- nodes started earlier then present a
            // certificate signed by a different key than the one the client
            // trusts (rcgen self-signed certs share the same subject DN), which
            // rustls rejects as `BadSignature`. Generate only when absent so all
            // nodes and clients share one keypair; this also keeps the
            // certificate stable across a restart.
            let should_generate = !(cert_dir.join("test_cert.pem").exists()
                && cert_dir.join("test_key.pem").exists());
            if should_generate {
                generate_test_certificates(cert_dir.to_str().unwrap()).map_err(|e| {
                    TestBinaryError::InvalidState {
                        message: format!("Failed to generate TLS certificates: {e}"),
                    }
                })?;
            }
            self.generated_cert_dir = Some(cert_dir);
        }
        Ok(())
    }

    /// Points the stdout and stderr of `command` at fresh capture files, after
    /// archiving the previous ones, or at the test's own streams in verbose
    /// mode.
    fn redirect_output(&mut self, command: &mut Command) -> Result<(), TestBinaryError> {
        let verbose = (std::env::var(TEST_VERBOSITY_ENV_VAR).is_ok()
            || self.envs.contains_key(TEST_VERBOSITY_ENV_VAR))
            && self.config.dump_logs_on_failure
            && !self.config.preserve_logs_on_restart;

        if verbose {
            command.stdout(Stdio::inherit());
            command.stderr(Stdio::inherit());
        } else {
            self.archive_previous_logs()?;
            let stdout_path = self.stdout_log_path();
            let stderr_path = self.stderr_log_path();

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
        Ok(())
    }

    fn archive_previous_logs(&mut self) -> Result<(), TestBinaryError> {
        if !self.config.preserve_logs_on_restart {
            return Ok(());
        }
        let (Some(stdout_path), Some(stderr_path)) = (&self.stdout_path, &self.stderr_path) else {
            return Ok(());
        };
        let archive_dir = self.context.base_dir().join(format!(
            "server_{}_incarnation_{}",
            self.server_id, self.log_incarnation
        ));
        archive_log_files(stdout_path, stderr_path, &archive_dir)?;
        self.log_incarnation += 1;
        Ok(())
    }

    /// How the most recent stop of a running process ended. A stop of a
    /// server that was not running clears it.
    #[must_use]
    pub const fn last_stop(&self) -> Option<StopOutcome> {
        self.last_stop
    }

    /// Send SIGTERM without waiting, so a caller can signal every node before
    /// it waits for any of them. The next [`TestBinary::stop`] waits for the
    /// exit and records the outcome. No-op when the server is not running.
    pub fn signal_stop(&mut self) {
        // The watchdog panics on any exit it did not expect.
        self.stop_watchdog();
        if let Some(child) = self.child_handle.as_ref() {
            // A child the watchdog already reaped may have handed its pid to
            // another process, so a dead node gets no signal; `stop` still
            // collects what the wait can tell about it.
            if super::common::is_process_alive(child.id()) {
                super::common::send_sigterm(child);
            }
            self.sigterm_sent_at = Some(Instant::now());
        }
    }

    /// The stderr log when it holds a panic that can leave a dead task behind.
    #[must_use]
    pub fn stderr_panic_report(&self) -> Option<String> {
        super::common::stderr_panic_report(&self.stderr_path)
    }

    /// True once this node has logged that its replica mesh is fully formed
    /// (connected to all expected peers). Cluster-only; a single-node server
    /// never emits the marker. Used by the cluster-readiness gate to ensure
    /// every replica has joined before the first client op, so no replica is
    /// a late joiner that misses early ops.
    #[must_use]
    pub fn replica_mesh_complete(&self) -> bool {
        self.stdout_contains("replica mesh complete")
    }

    /// True once this node has logged that it admits partition requests.
    /// A replica in a multi-node cluster refuses them as transient until it
    /// holds fresh quorum evidence, which arrives one probe round after the
    /// mesh forms. A single-node server never emits the marker.
    #[must_use]
    pub fn partition_admission_open(&self) -> bool {
        self.stdout_contains("partition admission opened")
    }

    /// True once this node's stdout log contains `marker`. Spec tests use
    /// this to pin server-side behavior that has no client-visible effect on
    /// this node (e.g. a follower completing a state transfer).
    #[must_use]
    pub fn stdout_contains(&self, marker: &str) -> bool {
        self.stdout_occurrences(marker) > 0
    }

    /// Number of times `marker` appears in this node's captured stdout, or in
    /// its own logs when verbose mode makes the child inherit stdout. Captured
    /// stdout is truncated on restart. The server log may span restarts, so
    /// restart-sensitive callers must compare against a pre-restart baseline.
    ///
    /// ANSI escape sequences are stripped before matching: the server colors
    /// its tracing fields, so a `key=value` marker never matches the raw
    /// bytes (`key\x1b[0m\x1b[2m=\x1b[0m value`).
    #[must_use]
    pub fn stdout_occurrences(&self, marker: &str) -> usize {
        self.stdout_plain().matches(marker).count()
    }

    /// This node's captured stdout with ANSI escapes stripped, or its own logs
    /// when verbose mode disables the capture. Empty when neither source is
    /// readable.
    ///
    /// For callers that need to PARSE a marker's fields (`checkpoint_op=193`
    /// reaches the file as `checkpoint_op\x1b[0m\x1b[2m=\x1b[0m193`) rather
    /// than just count occurrences of it.
    #[must_use]
    pub fn stdout_plain(&self) -> String {
        let captured = self
            .stdout_path
            .as_ref()
            .and_then(|path| fs::read_to_string(path).ok())
            .map(|log| strip_ansi(&log));
        captured.unwrap_or_else(|| {
            let own_logs = self.data_path().join("logs");
            let Ok(entries) = fs::read_dir(own_logs) else {
                return String::new();
            };
            let mut log = String::new();
            for entry in entries.flatten() {
                if let Ok(contents) = fs::read_to_string(entry.path()) {
                    log.push_str(&contents);
                }
            }
            log
        })
    }

    /// Returns a `ClientBuilder` using the test transport.
    ///
    /// # Errors
    ///
    /// [`TestBinaryError::InvalidState`] when no test transport is configured.
    pub fn test_client(&self) -> Result<ClientBuilder, TestBinaryError> {
        let transport = self
            .test_transport
            .ok_or_else(|| TestBinaryError::InvalidState {
                message: "No test transport configured".to_string(),
            })?;
        Ok(self.client_builder(transport))
    }

    /// Returns a TCP `ClientBuilder`. Call `.connect()` to create the client.
    ///
    /// # Errors
    ///
    /// Never at present: [`ClientBuilder::connect`] reports a transport that
    /// the server does not serve.
    pub fn tcp_client(&self) -> Result<ClientBuilder, TestBinaryError> {
        Ok(self.client_builder(TransportProtocol::Tcp))
    }

    /// Returns an HTTP `ClientBuilder`. Call `.connect()` to create the client.
    ///
    /// # Errors
    ///
    /// Never at present: [`ClientBuilder::connect`] reports a transport that
    /// the server does not serve.
    pub fn http_client(&self) -> Result<ClientBuilder, TestBinaryError> {
        Ok(self.client_builder(TransportProtocol::Http))
    }

    /// Returns a QUIC `ClientBuilder`. Call `.connect()` to create the client.
    ///
    /// # Errors
    ///
    /// Never at present: [`ClientBuilder::connect`] reports a transport that
    /// the server does not serve.
    pub fn quic_client(&self) -> Result<ClientBuilder, TestBinaryError> {
        Ok(self.client_builder(TransportProtocol::Quic))
    }

    /// Returns a WebSocket `ClientBuilder`. Call `.connect()` to create the client.
    ///
    /// # Errors
    ///
    /// Never at present: [`ClientBuilder::connect`] reports a transport that
    /// the server does not serve.
    pub fn websocket_client(&self) -> Result<ClientBuilder, TestBinaryError> {
        Ok(self.client_builder(TransportProtocol::WebSocket))
    }

    fn client_builder(&self, transport: TransportProtocol) -> ClientBuilder {
        let connection = ServerConnection {
            tcp_addr: self.addrs.tcp,
            http_addr: self.addrs.http,
            quic_addr: self.addrs.quic,
            websocket_addr: self.addrs.websocket,
            tls: self.config.tls.clone(),
            websocket_tls: self.config.websocket_tls.clone(),
            tls_ca_cert_path: self.tls_ca_cert_path(),
        };
        ClientBuilder::new(transport, connection)
    }

    fn build_envs(&mut self) -> Result<(), TestBinaryError> {
        // Pass through IGGY_* env vars from parent process, except those critical for test isolation.
        const PROTECTED_PREFIXES: &[&str] = &[
            "IGGY_PATH",
            "IGGY_TCP_ADDRESS",
            "IGGY_HTTP_ADDRESS",
            "IGGY_QUIC_ADDRESS",
            "IGGY_WEBSOCKET_ADDRESS",
        ];

        for (key, value) in std::env::vars() {
            if key.starts_with("IGGY_") && !PROTECTED_PREFIXES.iter().any(|p| key.starts_with(p)) {
                self.envs.entry(key).or_insert(value);
            }
        }

        let cpu_allocation = available_parallelism().map_or_else(
            |_| "0..4".to_string(),
            |parallelism| {
                let available_cpus = parallelism.get();
                if available_cpus >= 4 {
                    let mut rng = rand::rng();
                    let max_start = available_cpus - 4;
                    let start = rng.random_range(0..=max_start);
                    format!("{}..{}", start, start + 4)
                } else {
                    "all".to_string()
                }
            },
        );
        self.envs
            .entry("IGGY_SHARDING_CPU_ALLOCATION".to_string())
            .or_insert(cpu_allocation);
        // On a 4-core CI runner every server computes the same `0..4` range, so
        // pinned shards of concurrently running tests pile onto the same cores
        // and starve each other. Leave thread placement to the scheduler.
        self.envs
            .entry("IGGY_SHARDING_PIN_CORES".to_string())
            .or_insert_with(|| "false".to_string());

        self.envs
            .entry("IGGY_ROOT_USERNAME".to_string())
            .or_insert_with(|| DEFAULT_ROOT_USERNAME.to_string());
        self.envs
            .entry("IGGY_ROOT_PASSWORD".to_string())
            .or_insert_with(|| DEFAULT_ROOT_PASSWORD.to_string());

        let data_path = self.data_path();
        self.envs
            .insert("IGGY_PATH".to_string(), data_path.display().to_string());

        // Protocol enablement (special handling for defaults)
        if !self.config.quic_enabled {
            self.envs
                .entry("IGGY_QUIC_ENABLED".to_string())
                .or_insert_with(|| "false".to_string());
        }
        if !self.config.websocket_enabled {
            self.envs
                .entry("IGGY_WEBSOCKET_ENABLED".to_string())
                .or_insert_with(|| "false".to_string());
        }
        if !self.config.http_enabled {
            self.envs
                .entry("IGGY_HTTP_ENABLED".to_string())
                .or_insert_with(|| "false".to_string());
        }

        // Encryption (special handling for key injection)
        if let Some(ref enc) = self.config.encryption {
            self.envs
                .entry("IGGY_ENCRYPTION_ENABLED".to_string())
                .or_insert_with(|| "true".to_string());
            self.envs
                .entry("IGGY_ENCRYPTION_KEY".to_string())
                .or_insert_with(|| enc.key.clone());
        }

        if let Some(tls) = self.config.tls.clone() {
            self.set_tls_envs("TCP", &tls);
        }
        if let Some(tls) = self.config.websocket_tls.clone() {
            self.set_tls_envs("WEBSOCKET", &tls);
        }

        // Extra envs from config (includes resolved config paths from macro).
        // Validated first: a name no config leaf reads is a silent no-op, and
        // a test that believes it configured the server but did not is worse
        // than one that fails to start.
        if let Err(report) = crate::harness::config::validate_env_var_names(&self.config.extra_envs)
        {
            panic!("invalid extra_envs for the test server:\n{report}");
        }
        for (k, v) in &self.config.extra_envs {
            self.envs.insert(k.clone(), v.clone());
        }

        self.set_protocol_addresses()
    }

    fn set_tls_envs(&mut self, protocol: &str, tls: &crate::harness::config::TlsConfig) {
        self.envs
            .entry(format!("IGGY_{protocol}_TLS_ENABLED"))
            .or_insert_with(|| "true".to_string());

        let self_signed_str = if tls.self_signed { "true" } else { "false" };
        self.envs
            .entry(format!("IGGY_{protocol}_TLS_SELF_SIGNED"))
            .or_insert_with(|| self_signed_str.to_string());

        if !tls.self_signed {
            let cert_dir = self.generated_cert_dir.as_ref().unwrap_or(&tls.cert_dir);
            self.envs
                .entry(format!("IGGY_{protocol}_TLS_CERT_FILE"))
                .or_insert_with(|| cert_dir.join("test_cert.pem").display().to_string());
            self.envs
                .entry(format!("IGGY_{protocol}_TLS_KEY_FILE"))
                .or_insert_with(|| cert_dir.join("test_key.pem").display().to_string());
        }
    }

    fn set_protocol_addresses(&mut self) -> Result<(), TestBinaryError> {
        // Cluster mode: port reserver and addresses are pre-set by builder
        if self.port_reserver.is_some() {
            debug_assert!(
                self.addrs.tcp.is_some()
                    || self.addrs.http.is_some()
                    || self.addrs.quic.is_some()
                    || self.addrs.websocket.is_some(),
                "port_reserver set but no addresses configured"
            );
            return Ok(());
        }

        // Ephemeral ports: every enabled transport binds `:0` and
        // `verify_bound_ports` adopts what the OS chose from the dumped runtime
        // config. Ahead of the restart branch so a restart discovers afresh
        // instead of pinning a port the OS may have handed out elsewhere since.
        if self.config.ephemeral_ports {
            self.addrs = ServerProtocolAddr::empty();
            let unbound = SocketAddr::new(self.config.ip_kind.loopback(), 0).to_string();
            self.envs
                .insert("IGGY_TCP_ADDRESS".to_string(), unbound.clone());
            if self.config.http_enabled {
                self.envs
                    .insert("IGGY_HTTP_ADDRESS".to_string(), unbound.clone());
            }
            if self.config.quic_enabled {
                self.envs
                    .insert("IGGY_QUIC_ADDRESS".to_string(), unbound.clone());
            }
            if self.config.websocket_enabled {
                self.envs
                    .insert("IGGY_WEBSOCKET_ADDRESS".to_string(), unbound);
            }
            return Ok(());
        }

        // Restart case: reuse existing addresses to maintain consistency
        if self.addrs.tcp.is_some()
            || self.addrs.http.is_some()
            || self.addrs.quic.is_some()
            || self.addrs.websocket.is_some()
        {
            if let Some(tcp) = self.addrs.tcp {
                self.envs
                    .insert("IGGY_TCP_ADDRESS".to_string(), tcp.to_string());
            }
            if let Some(http) = self.addrs.http {
                self.envs
                    .insert("IGGY_HTTP_ADDRESS".to_string(), http.to_string());
            }
            if let Some(quic) = self.addrs.quic {
                self.envs
                    .insert("IGGY_QUIC_ADDRESS".to_string(), quic.to_string());
            }
            if let Some(websocket) = self.addrs.websocket {
                self.envs
                    .insert("IGGY_WEBSOCKET_ADDRESS".to_string(), websocket.to_string());
            }
            return Ok(());
        }

        let reserver = PortReserver::reserve(self.config.ip_kind, &self.config)?;
        let addrs = reserver.addresses();

        if let Some(tcp) = addrs.tcp {
            self.envs
                .insert("IGGY_TCP_ADDRESS".to_string(), tcp.to_string());
            self.addrs.tcp = Some(tcp);
        }

        if let Some(http) = addrs.http {
            self.envs
                .insert("IGGY_HTTP_ADDRESS".to_string(), http.to_string());
            self.addrs.http = Some(http);
        }

        if let Some(quic) = addrs.quic {
            self.envs
                .insert("IGGY_QUIC_ADDRESS".to_string(), quic.to_string());
            self.addrs.quic = Some(quic);
        }

        if let Some(websocket) = addrs.websocket {
            self.envs
                .insert("IGGY_WEBSOCKET_ADDRESS".to_string(), websocket.to_string());
            self.addrs.websocket = Some(websocket);
        }

        self.port_reserver = Some(reserver);
        Ok(())
    }

    fn wait_for_server_ready(&mut self) -> Result<(), TestBinaryError> {
        let data_path = self.data_path();
        let config_path = data_path.join(CONFIG_DUMP_PATH);

        let max_attempts = (MAX_PORT_WAIT_DURATION_S * 1000) / SLEEP_INTERVAL_MS;
        let deadline = Instant::now() + Duration::from_secs(MAX_PORT_WAIT_DURATION_S);

        for _ in 0..max_attempts {
            if let Some(child) = self.child_handle.as_mut()
                && let Ok(Some(status)) = child.try_wait()
            {
                let (stdout, stderr) = self.failure_logs();
                return Err(TestBinaryError::ProcessCrashed {
                    binary: self.launched_binary(),
                    exit_code: status.code(),
                    stdout,
                    stderr,
                });
            }

            if config_path.exists() {
                match self.verify_bound_ports(&config_path) {
                    Ok(()) => return Ok(()),
                    Err(TestBinaryError::InvalidState { message })
                        if message.starts_with("Failed to read server config at ")
                            || message.starts_with("Failed to parse server config:") => {}
                    Err(err) => return Err(err),
                }
            }

            if Instant::now() >= deadline {
                break;
            }

            sleep(Duration::from_millis(SLEEP_INTERVAL_MS));
        }

        Err(TestBinaryError::StartupTimeout {
            binary: self.launched_binary(),
            timeout_secs: MAX_PORT_WAIT_DURATION_S,
        })
    }

    /// Reconcile the dumped runtime config with the addresses this handle
    /// holds: a pre-reserved address must be the one the server bound, and an
    /// address the handle does not know yet (`ephemeral_ports`) is adopted
    /// from the dump.
    fn verify_bound_ports(&mut self, config_path: &Path) -> Result<(), TestBinaryError> {
        let content =
            fs::read_to_string(config_path).map_err(|e| TestBinaryError::InvalidState {
                message: format!(
                    "Failed to read server config at {}: {e}",
                    config_path.display()
                ),
            })?;

        let config: Value =
            toml::from_str(&content).map_err(|e| TestBinaryError::InvalidState {
                message: format!("Failed to parse server config: {e}"),
            })?;

        let transports = [
            ("TCP", "tcp", &mut self.addrs.tcp),
            ("HTTP", "http", &mut self.addrs.http),
            ("QUIC", "quic", &mut self.addrs.quic),
            ("WebSocket", "websocket", &mut self.addrs.websocket),
        ];
        let mut mismatches = Vec::new();
        for (label, section, expected) in transports {
            match (*expected, Self::extract_address(&config, section)?) {
                (Some(expected), Some(bound)) if expected != bound => {
                    mismatches.push(format!("{label}: expected {expected}, got {bound}"));
                }
                (None, Some(bound)) => *expected = Some(bound),
                _ => {}
            }
        }

        if !mismatches.is_empty() {
            return Err(TestBinaryError::InvalidState {
                message: format!(
                    "Server bound to unexpected ports:\n  {}",
                    mismatches.join("\n  ")
                ),
            });
        }

        Ok(())
    }

    /// The address a transport section reports, when it marks the transport
    /// enabled: a disabled transport keeps its configured address in the dump
    /// without ever binding it. Every section is serialized with both keys
    /// whether or not the transport is enabled, so a section or key still
    /// absent is a dump being written, not a disabled transport.
    fn extract_address(
        config: &Value,
        protocol: &str,
    ) -> Result<Option<SocketAddr>, TestBinaryError> {
        let incomplete = || TestBinaryError::InvalidState {
            message: INCOMPLETE_DUMP_MESSAGE.to_string(),
        };
        let section = config.get(protocol).ok_or_else(incomplete)?;
        let enabled = section
            .get("enabled")
            .and_then(Value::as_bool)
            .ok_or_else(incomplete)?;
        if !enabled {
            return Ok(None);
        }
        let address = section
            .get("address")
            .and_then(Value::as_str)
            .ok_or_else(incomplete)?;
        address
            .parse()
            .map(Some)
            .map_err(|error| TestBinaryError::InvalidState {
                message: format!(
                    "Server config {protocol}.address {address:?} is not a socket address: {error}"
                ),
            })
    }

    fn start_watchdog(&mut self) {
        let Some(child) = &self.child_handle else {
            return;
        };
        let pid = child.id();
        let stop_signal = self.watchdog_stop.clone();
        let stdout_path = self.stdout_path.clone();
        let stderr_path = self.stderr_path.clone();
        let dump_logs_on_failure = self.config.dump_logs_on_failure;

        let handle = thread::Builder::new()
            .name("test-server-watchdog".to_string())
            .spawn(move || {
                Self::watchdog_loop(
                    pid,
                    &stop_signal,
                    stdout_path.as_deref(),
                    stderr_path.as_deref(),
                    dump_logs_on_failure,
                );
            })
            .expect("Failed to spawn watchdog thread");

        self.watchdog_handle = Some(handle);
    }

    fn watchdog_loop(
        pid: u32,
        stop_signal: &AtomicBool,
        stdout_path: Option<&Path>,
        stderr_path: Option<&Path>,
        dump_logs_on_failure: bool,
    ) {
        const CHECK_INTERVAL: Duration = Duration::from_millis(100);

        loop {
            if stop_signal.load(Ordering::SeqCst) {
                return;
            }

            if !super::common::is_process_alive(pid) {
                let (stdout_content, stderr_content) =
                    failure_logs(stdout_path, stderr_path, dump_logs_on_failure);

                let exit_status = super::common::reap_exit_status(pid)
                    .unwrap_or_else(|| "unavailable (already reaped)".to_string());

                panic!(
                    "Server process (PID {pid}) has died unexpectedly! Exit status: {exit_status}\n\
                     === STDOUT ===\n{stdout_content}\n\n\
                     === STDERR ===\n{stderr_content}"
                );
            }

            thread::sleep(CHECK_INTERVAL);
        }
    }

    fn stop_watchdog(&mut self) {
        self.watchdog_stop.store(true, Ordering::SeqCst);
        if let Some(handle) = self.watchdog_handle.take() {
            let _ = handle.join();
        }
    }
}

impl ServerHandle {
    /// Create a server handle with custom ID and cluster configuration.
    #[must_use]
    pub fn with_cluster_config(
        config: TestServerConfig,
        context: Arc<TestContext>,
        server_id: u32,
        cluster_envs: HashMap<String, String>,
    ) -> Self {
        Self {
            server_id,
            config,
            context,
            envs: cluster_envs,
            child_handle: None,
            addrs: ServerProtocolAddr::empty(),
            stdout_path: None,
            stderr_path: None,
            log_incarnation: 0,
            watchdog_handle: None,
            watchdog_stop: Arc::new(AtomicBool::new(false)),
            generated_cert_dir: None,
            port_reserver: None,
            test_transport: None,
            mcp: None,
            connectors_runtime: None,
            open_files_limit: None,
            extra_args: Vec::new(),
            last_stop: None,
            sigterm_sent_at: None,
        }
    }

    /// A stopped node outside this node's roster, with id `slot`: the same
    /// server config and cluster settings, its own ports, and
    /// `IGGY_CLUSTER_JOIN_ENDPOINT` set to its replica address.
    ///
    /// # Errors
    ///
    /// [`TestBinaryError::InvalidState`] when no free port slot can be
    /// reserved, as in [`crate::harness::SinglePortReserver::new`].
    pub fn joiner(&self, slot: u8) -> Result<Self, TestBinaryError> {
        let reserver = PortReserver::reserve(self.config.ip_kind, &self.config)?;
        let addrs = reserver.addresses();
        let mut envs: HashMap<String, String> = self
            .envs
            .iter()
            .filter(|(key, _)| {
                key.starts_with("IGGY_CLUSTER_")
                    || key.as_str() == "IGGY_MESSAGE_BUS_RECONNECT_PERIOD"
            })
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        for (key, address) in [
            ("IGGY_TCP_ADDRESS", addrs.tcp),
            ("IGGY_HTTP_ADDRESS", addrs.http),
            ("IGGY_QUIC_ADDRESS", addrs.quic),
            ("IGGY_WEBSOCKET_ADDRESS", addrs.websocket),
            ("IGGY_CLUSTER_JOIN_ENDPOINT", addrs.tcp_replica),
        ] {
            if let Some(address) = address {
                envs.insert(key.to_owned(), address.to_string());
            }
        }
        let mut joiner = Self::with_cluster_config(
            self.config.clone(),
            Arc::clone(&self.context),
            u32::from(slot),
            envs,
        );
        joiner.set_port_reserver(reserver);
        Ok(joiner)
    }

    /// The logical join destination, including names with no local DNS record.
    #[must_use]
    pub fn join_target(&self) -> Option<iggy_common::ReplicaEndpoint> {
        const KEY: &str = "IGGY_CLUSTER_JOIN_ENDPOINT";
        self.env(KEY)
            .or_else(|| self.envs.get(KEY).map(String::as_str))?
            .parse()
            .ok()
    }

    /// Literal address reserved for a joiner before a DNS override.
    #[must_use]
    pub fn join_endpoint(&self) -> Option<SocketAddr> {
        self.join_target()?.socket()
    }

    /// Set a pre-reserved port reserver (used by cluster builder).
    pub fn set_port_reserver(&mut self, reserver: crate::harness::port_reserver::PortReserver) {
        let addrs = reserver.addresses();
        self.addrs.tcp = addrs.tcp;
        self.addrs.http = addrs.http;
        self.addrs.quic = addrs.quic;
        self.addrs.websocket = addrs.websocket;
        self.port_reserver = Some(reserver);
    }

    /// Set the test transport (used by harness builder).
    pub const fn set_test_transport(&mut self, transport: iggy_common::TransportProtocol) {
        self.test_transport = Some(transport);
    }

    /// Point the next `start()` at a different server binary.
    ///
    /// `start()` re-reads `config.executable_path` on every call, so a test
    /// can boot one build, then restart the SAME data directory under another
    /// one. `None` restores the cargo-built binary of the crate under test,
    /// which is why this takes an explicit `Option` rather than
    /// `impl Into<String>`.
    pub fn set_executable_path(&mut self, path: Option<String>) {
        self.config.executable_path = path;
    }

    /// Set the soft and hard `RLIMIT_NOFILE` of the next `start()`, or `None`
    /// to inherit the limits of the test process. The server raises its soft
    /// limit to the hard one at boot, so only a lowered hard limit holds.
    pub const fn set_open_files_limit(&mut self, limit: Option<u64>) {
        self.open_files_limit = limit;
    }

    /// Pass `args` to the server on every later start, after `--replica-id`.
    pub fn set_extra_args(&mut self, args: Vec<String>) {
        self.extra_args = args;
    }

    /// Configure MCP server for this iggy server.
    pub fn set_mcp_config(&mut self, config: McpConfig) {
        self.mcp = Some(McpHandle::with_server_id(
            config,
            self.context.clone(),
            self.server_id,
        ));
    }

    /// Configure connectors runtime for this iggy server.
    pub fn set_connectors_runtime_config(&mut self, config: ConnectorsRuntimeConfig) {
        self.connectors_runtime = Some(ConnectorsRuntimeHandle::with_server_id(
            config,
            self.context.clone(),
            self.server_id,
        ));
    }

    /// Get reference to MCP handle if configured.
    #[must_use]
    pub const fn mcp(&self) -> Option<&McpHandle> {
        self.mcp.as_ref()
    }

    /// Get mutable reference to MCP handle if configured.
    pub const fn mcp_mut(&mut self) -> Option<&mut McpHandle> {
        self.mcp.as_mut()
    }

    /// Get reference to connectors runtime handle if configured.
    #[must_use]
    pub const fn connectors_runtime(&self) -> Option<&ConnectorsRuntimeHandle> {
        self.connectors_runtime.as_ref()
    }

    /// Get mutable reference to connectors runtime handle if configured.
    pub const fn connectors_runtime_mut(&mut self) -> Option<&mut ConnectorsRuntimeHandle> {
        self.connectors_runtime.as_mut()
    }

    /// Start dependent binaries (MCP, connectors runtime) after server is ready.
    ///
    /// # Errors
    ///
    /// [`TestBinaryError::InvalidState`] when a dependent is configured but
    /// the server has no TCP address, and the errors of [`TestBinary::start`]
    /// and [`IggyServerDependent::wait_ready`] of a dependent. If a readiness
    /// check fails, the harness tries to stop that dependent. It also tries to
    /// stop MCP if the connectors runtime fails its readiness check. If the
    /// runtime fails to start, MCP stays running.
    pub async fn start_dependents(&mut self) -> Result<(), TestBinaryError> {
        let has_dependents = self.mcp.is_some() || self.connectors_runtime.is_some();

        if has_dependents && self.addrs.tcp.is_none() {
            return Err(TestBinaryError::InvalidState {
                message: "TCP address required for MCP/ConnectorsRuntime but not configured"
                    .to_string(),
            });
        }

        let tcp_addr = self.addrs.tcp;

        if let Some(ref mut mcp) = self.mcp {
            if let Some(addr) = tcp_addr {
                mcp.set_iggy_address(addr);
            }
            mcp.start()?;
            if let Err(e) = mcp.wait_ready().await {
                let _ = mcp.stop();
                return Err(e);
            }
        }

        if let Some(ref mut connectors_runtime) = self.connectors_runtime {
            if let Some(addr) = tcp_addr {
                connectors_runtime.set_iggy_address(addr);
            }
            connectors_runtime.start()?;
            if let Err(e) = connectors_runtime.wait_ready().await {
                let _ = connectors_runtime.stop();
                if let Some(ref mut mcp) = self.mcp {
                    let _ = mcp.stop();
                }
                return Err(e);
            }
        }

        Ok(())
    }

    /// Stop dependent binaries.
    ///
    /// Attempts to stop all dependents even if one fails. Returns the first error encountered.
    ///
    /// # Errors
    ///
    /// The first error of [`TestBinary::stop`] of the connectors runtime, then
    /// of MCP.
    pub fn stop_dependents(&mut self) -> Result<(), TestBinaryError> {
        let connectors_runtime_stopped = self
            .connectors_runtime
            .as_mut()
            .map_or(Ok(()), TestBinary::stop);
        let mcp_stopped = self.mcp.as_mut().map_or(Ok(()), TestBinary::stop);
        connectors_runtime_stopped.and(mcp_stopped)
    }

    /// Collect logs from server and its dependent binaries.
    #[must_use]
    pub fn collect_all_logs(&self) -> ServerLogs {
        ServerLogs {
            server: self.collect_logs(),
            mcp: self.mcp.as_ref().map(McpHandle::collect_logs),
            connectors_runtime: self
                .connectors_runtime
                .as_ref()
                .map(ConnectorsRuntimeHandle::collect_logs),
        }
    }
}

/// Collected logs from a server and its dependent binaries.
#[derive(Debug)]
pub struct ServerLogs {
    /// The stdout and stderr of the server.
    pub server: (String, String),
    /// The stdout and stderr of MCP, `None` when MCP is not configured.
    pub mcp: Option<(String, String)>,
    /// The stdout and stderr of the connectors runtime, `None` when it is not
    /// configured.
    pub connectors_runtime: Option<(String, String)>,
}

impl TestBinary for ServerHandle {
    type Config = TestServerConfig;

    fn with_config(config: Self::Config, context: Arc<TestContext>) -> Self {
        Self {
            server_id: 0,
            config,
            context,
            envs: HashMap::new(),
            child_handle: None,
            addrs: ServerProtocolAddr::empty(),
            stdout_path: None,
            stderr_path: None,
            log_incarnation: 0,
            watchdog_handle: None,
            watchdog_stop: Arc::new(AtomicBool::new(false)),
            generated_cert_dir: None,
            port_reserver: None,
            test_transport: None,
            mcp: None,
            connectors_runtime: None,
            open_files_limit: None,
            extra_args: Vec::new(),
            last_stop: None,
            sigterm_sent_at: None,
        }
    }

    fn start(&mut self) -> Result<(), TestBinaryError> {
        self.prepare_tls_certificates()?;

        self.build_envs()?;

        let data_path = self.data_path();
        let config_path = data_path.join(CONFIG_DUMP_PATH);
        if config_path.exists() {
            let _ = fs::remove_file(&config_path);
        }

        let launched_binary = self.launched_binary();
        let mut command = if let Some(ref path) = self.config.executable_path {
            let path_ref = Path::new(path);
            if path_ref.components().count() == 1 && !path_ref.exists() {
                cargo_bin_command(path)?
            } else {
                Command::new(path)
            }
        } else {
            cargo_bin_command(Self::default_server_binary())?
        };

        command.env("IGGY_PATH", data_path.display().to_string());
        // VSR multi-node tests spawn N shards per node * M nodes per test;
        // the 4096-entry per-ring default exhausts dev memlock budgets
        // (`ulimit -l` is commonly 8 MiB). Shrink unless the caller already
        // supplied an explicit value via `extra_envs` or the parent env.
        if !self.envs.contains_key("IGGY_SHARD_RUNTIME_CAPACITY")
            && std::env::var("IGGY_SHARD_RUNTIME_CAPACITY").is_err()
        {
            command.env("IGGY_SHARD_RUNTIME_CAPACITY", "256");
        }
        // An explicit config-level override must be the test's logging
        // contract. The server gives `RUST_LOG` precedence, so inheriting an
        // ambient value could silently filter out markers the test asserts.
        // A caller that explicitly puts `RUST_LOG` in `extra_envs` adds it back
        // through `command.envs` below.
        if self.config.extra_envs.contains_key("IGGY_LOGGING_LEVEL") {
            command.env_remove("RUST_LOG");
        }
        command.envs(&self.envs);
        for key in &self.config.removed_envs {
            command.env_remove(key);
        }
        if let Some(current_dir) = &self.config.current_dir {
            command.current_dir(current_dir);
        }

        if let Some(limit) = self.open_files_limit {
            let rlimit = libc::rlimit {
                rlim_cur: limit as libc::rlim_t,
                rlim_max: limit as libc::rlim_t,
            };
            // SAFETY: the hook runs in the forked child before `exec`, where
            // only async-signal-safe calls are sound. `setrlimit` is one, and
            // the hook touches nothing but its own copy of `rlimit`.
            #[expect(
                unsafe_code,
                reason = "the `pre_exec` hook runs in the forked child before `exec`, calls only \
                          `setrlimit`, which is async-signal-safe, reads `errno` on failure and \
                          touches nothing but its own copy of `rlimit`"
            )]
            unsafe {
                command.pre_exec(move || {
                    if libc::setrlimit(libc::RLIMIT_NOFILE, &raw const rlimit) == 0 {
                        Ok(())
                    } else {
                        Err(std::io::Error::last_os_error())
                    }
                });
            }
        }

        // `--replica-id` is the single identity input expected by the
        // server when cluster mode is enabled; every node sees the same
        // roster, except that with peer relays each node's peers carry the
        // relay ports that node dials. Pass the harness's `server_id`
        // unconditionally; bootstrap only validates it when
        // `cluster.enabled=true`, so single-node tests see no effect.
        command.arg("--replica-id").arg(self.server_id.to_string());
        command.args(&self.extra_args);

        self.redirect_output(&mut command)?;

        let child = command.spawn().map_err(|e| TestBinaryError::ProcessSpawn {
            binary: launched_binary,
            source: e,
        })?;
        self.child_handle = Some(child);
        self.sigterm_sent_at = None;
        self.watchdog_stop = Arc::new(AtomicBool::new(false));

        self.wait_for_server_ready()?;

        self.start_watchdog();

        Ok(())
    }

    fn stop(&mut self) -> Result<(), TestBinaryError> {
        self.stop_watchdog();
        self.last_stop = None;
        let sigterm_sent_at = self.sigterm_sent_at.take();

        if let Some(child) = self.child_handle.take() {
            let stopped = match sigterm_sent_at {
                Some(sent_at) => super::common::wait_or_kill(child, sent_at + SIGTERM_TIMEOUT),
                None => super::common::graceful_kill(child),
            };
            let output = stopped.child.wait_with_output();
            self.last_stop = Some(StopOutcome {
                exit_status: output.as_ref().ok().map(|output| output.status),
                killed_after_timeout: stopped.killed_after_timeout,
                wait_error: stopped
                    .wait_error
                    .or_else(|| output.as_ref().err().map(io::Error::kind)),
            });

            if let Ok(output) = output {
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
        self.pid().is_some_and(super::common::is_process_alive)
    }

    fn assert_running(&self) {
        if let Some(pid) = self.pid().filter(|&p| !super::common::is_process_alive(p)) {
            let (stdout, stderr) = self.failure_logs();
            panic!(
                "Server process (pid {pid}) has crashed\n\n\
                 === STDOUT ===\n{stdout}\n\n\
                 === STDERR ===\n{stderr}"
            );
        }
    }

    fn pid(&self) -> Option<u32> {
        self.child_handle.as_ref().map(Child::id)
    }
}

impl Restartable for ServerHandle {
    /// Restart the server process only.
    ///
    /// Stops dependents (MCP, `ConnectorsRuntime`) and the server, then restarts only the server.
    /// Dependents are NOT restarted - callers must manually call `start_dependents()` if needed.
    fn restart(&mut self) -> Result<(), TestBinaryError> {
        let cleanup = self.config.cleanup;
        self.config.cleanup = false;
        self.stop_dependents()?;
        self.stop()?;
        self.config.cleanup = cleanup;
        self.start()
    }
}

impl ServerHandle {
    /// Stop this node, delete its data directory, then start it again -- a
    /// node that rejoins the cluster with no on-disk history, as a fresh
    /// operator-provisioned replacement or a wiped disk does.
    ///
    /// Distinct from [`Restartable::restart`], which preserves the WAL and so
    /// exercises the recovery-with-history path. The empty data directory is
    /// what forces the state-transfer join: local recovery has nothing, and
    /// the committed prefix the node missed no longer exists as WAL entries on
    /// the peers that checkpointed it.
    ///
    /// # Errors
    ///
    /// The errors of [`Self::stop_dependents`] and [`TestBinary::start`], and
    /// [`TestBinaryError::FileSystemError`] when the data directory cannot be
    /// deleted.
    pub fn restart_from_clean_slate(&mut self) -> Result<(), TestBinaryError> {
        self.stop_dependents()?;
        self.stop()?;

        let data_path = self.data_path();
        if data_path.exists() {
            fs::remove_dir_all(&data_path).map_err(|source| TestBinaryError::FileSystemError {
                path: data_path,
                source,
            })?;
        }

        self.start()
    }

    /// Kill the server with SIGKILL: no shutdown hook runs, nothing buffered
    /// in process memory is flushed. Models a real crash, unlike
    /// [`TestBinary::stop`] whose graceful shutdown flushes state before exit.
    ///
    /// Restart afterwards with [`TestBinary::start`]. Taking `child_handle`
    /// makes the eventual `Drop -> stop()` a no-op.
    ///
    /// # Errors
    ///
    /// Never at present: a failed wait for the killed process is ignored.
    pub fn kill(&mut self) -> Result<(), TestBinaryError> {
        // Watchdog must stop BEFORE the signal lands: it polls liveness every
        // 100ms and panics on unexpected process death.
        self.stop_watchdog();
        self.last_stop = None;
        self.sigterm_sent_at = None;
        if let Some(mut child) = self.child_handle.take() {
            // SAFETY: plain syscall. The watchdog is already joined, so its
            // unexpected-death path (a raw waitpid) can no longer reap this
            // pid, and `Child` has not waited yet; the worst case is a signal
            // to an already-dead but unreaped zombie, which is harmless. The
            // result is deliberately discarded for the same reason.
            #[expect(
                unsafe_code,
                reason = "`kill` takes only integers and touches no memory of this process"
            )]
            unsafe {
                libc::kill(child.id() as libc::pid_t, libc::SIGKILL);
            }
            // Reap via the owned Child, not reap_exit_status: a raw waitpid
            // would race Child's own bookkeeping.
            let _ = child.wait();
        }
        Ok(())
    }

    /// Disarm the watchdog ahead of an exit the test causes on purpose. The
    /// watchdog panics on any exit, and its reap would take the exit status
    /// that [`Self::wait_for_exit`] reports.
    pub fn expect_exit(&mut self) {
        self.stop_watchdog();
    }

    /// Wait up to `timeout` for the server to exit by itself, after
    /// [`Self::expect_exit`], and return its exit status. Restart it
    /// afterwards with [`TestBinary::start`].
    ///
    /// # Errors
    ///
    /// [`TestBinaryError::NotStarted`] when no process runs,
    /// [`TestBinaryError::Io`] when the process cannot be polled, and
    /// [`TestBinaryError::InvalidState`] when it still runs after `timeout`.
    pub fn wait_for_exit(&mut self, timeout: Duration) -> Result<ExitStatus, TestBinaryError> {
        let child = self
            .child_handle
            .as_mut()
            .ok_or(TestBinaryError::NotStarted)?;
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(status) = child.try_wait()? {
                self.child_handle = None;
                return Ok(status);
            }
            if Instant::now() >= deadline {
                return Err(TestBinaryError::InvalidState {
                    message: format!(
                        "the server was still running {timeout:?} after the test expected it to exit"
                    ),
                });
            }
            sleep(Duration::from_millis(SLEEP_INTERVAL_MS));
        }
    }

    /// Names this node in the log dumps. A cluster failure prints every
    /// node's logs back to back and the server never logs its own identity,
    /// so without this the reader cannot tell which replica wrote what.
    fn log_label(&self) -> String {
        self.addrs.tcp.map_or_else(
            || format!("Iggy server replica {}", self.server_id),
            |tcp| format!("Iggy server replica {} (tcp {tcp})", self.server_id),
        )
    }
}

impl Drop for ServerHandle {
    fn drop(&mut self) {
        // Reap the child before `port_reserver` drops: `Child::drop` detaches
        // without waiting, so the freed slot could be reused while this server
        // still holds its ports.
        let _ = self.stop();
        let label = self.log_label();
        if let Some(report) = super::common::stderr_panic_report(&self.stderr_path) {
            let report = if self.config.dump_logs_on_failure {
                report
            } else {
                concise_log(self.stderr_path.as_deref())
            };
            if std::thread::panicking() {
                // Ahead of the full dump, which buries these lines under the
                // complete stdout of every node.
                eprintln!("{label} panicked:\n{report}");
            } else {
                // A dead task leaves the process alive and the test green;
                // failing here is the only thing that surfaces it. The panic
                // unwinds out of this `Drop` before the dump below runs, so
                // print this node's logs first.
                let (stdout, stderr) = self.failure_logs();
                eprintln!("{label} stdout:\n{stdout}");
                eprintln!("{label} stderr:\n{stderr}");
                panic!("{label} panicked:\n{report}");
            }
        }
        if std::thread::panicking() {
            let (stdout, stderr) = self.failure_logs();
            eprintln!("{label} stdout:\n{stdout}");
            eprintln!("{label} stderr:\n{stderr}");
        }
    }
}

fn archive_log_files(
    stdout_path: &Path,
    stderr_path: &Path,
    archive_dir: &Path,
) -> Result<(), TestBinaryError> {
    fs::create_dir(archive_dir).map_err(|source| TestBinaryError::FileSystemError {
        path: archive_dir.to_path_buf(),
        source,
    })?;
    for (source_path, name) in [(stdout_path, "stdout.log"), (stderr_path, "stderr.log")] {
        let archive_path = archive_dir.join(name);
        fs::copy(source_path, &archive_path).map_err(|source| {
            TestBinaryError::FileSystemError {
                path: archive_path,
                source,
            }
        })?;
    }
    Ok(())
}

fn failure_logs(
    stdout_path: Option<&Path>,
    stderr_path: Option<&Path>,
    dump_logs_on_failure: bool,
) -> (String, String) {
    if dump_logs_on_failure {
        super::common::read_logs(stdout_path, stderr_path)
    } else {
        (concise_log(stdout_path), concise_log(stderr_path))
    }
}

fn concise_log(path: Option<&Path>) -> String {
    let Some(path) = path else {
        return "[No captured log]".to_owned();
    };
    match log_tail(path) {
        Ok(tail) => format!("{} (tail):\n{tail}", path.display()),
        Err(error) => format!("{} (unreadable: {error})", path.display()),
    }
}

fn log_tail(path: &Path) -> std::io::Result<String> {
    let mut file = File::open(path)?;
    let start = file
        .metadata()?
        .len()
        .saturating_sub(FAILURE_LOG_TAIL_BYTES);
    file.seek(SeekFrom::Start(start))?;
    let mut bytes = Vec::new();
    file.take(FAILURE_LOG_TAIL_BYTES).read_to_end(&mut bytes)?;
    let text = String::from_utf8_lossy(&bytes);
    let mut lines: Vec<&str> = text.lines().rev().take(FAILURE_LOG_TAIL_LINES).collect();
    lines.reverse();
    Ok(lines.join("\n"))
}

/// Drop ANSI escape sequences (`ESC [ ... <letter>`) so log markers match
/// the text an operator sees, not the color codes around it.
fn strip_ansi(log: &str) -> String {
    let mut out = String::with_capacity(log.len());
    let mut chars = log.chars();
    while let Some(current) = chars.next() {
        if current == '\u{1b}' {
            for escaped in chars.by_ref() {
                if escaped.is_ascii_alphabetic() {
                    break;
                }
            }
        } else {
            out.push(current);
        }
    }
    out
}

fn generate_test_certificates(cert_dir: &str) -> Result<(), Box<dyn std::error::Error>> {
    fs::create_dir_all(cert_dir)?;

    let subject_alt_names = vec![
        "localhost".to_string(),
        "127.0.0.1".to_string(),
        "::1".to_string(),
    ];

    let cert = rcgen::generate_simple_self_signed(subject_alt_names)?;

    let cert_path = Path::new(cert_dir).join("test_cert.pem");
    let mut cert_file = File::create(&cert_path)?;
    cert_file.write_all(cert.cert.pem().as_bytes())?;

    let key_path = Path::new(cert_dir).join("test_key.pem");
    let mut key_file = File::create(&key_path)?;
    key_file.write_all(cert.signing_key.serialize_pem().as_bytes())?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{
        FAILURE_LOG_TAIL_LINES, ServerHandle, TestBinaryError, archive_log_files, failure_logs,
    };
    use crate::harness::config::TestServerConfig;
    use crate::harness::context::TestContext;
    use crate::harness::traits::TestBinary;
    use std::collections::HashMap;
    use std::fmt::Write as _;
    use std::fs;
    use std::io::ErrorKind;
    use std::sync::Arc;
    use tempfile::tempdir;

    #[test]
    fn given_a_selected_target_config_when_preflighting_should_use_the_next_launch_environment() {
        let context = Arc::new(TestContext::new(Some("preflight_envs".to_owned()), true).unwrap());
        let mut server = ServerHandle::with_config(TestServerConfig::default(), context);
        server.envs.insert(
            "IGGY_CONFIG_PATH".to_owned(),
            "/source/config.toml".to_owned(),
        );
        server
            .envs
            .insert("IGGY_SYSTEM_PATH".to_owned(), "/source/system".to_owned());
        server
            .envs
            .insert("IGGY_HTTP_ENABLED".to_owned(), "false".to_owned());
        server.add_env("IGGY_CONFIG_PATH", "/target/config.toml");
        server.remove_env("IGGY_HTTP_ENABLED");
        let overrides =
            HashMap::from([("IGGY_METADATA_JOURNAL_SLOTS".to_owned(), "512".to_owned())]);

        let envs = server.preflight_envs(&overrides);

        assert_eq!(
            envs.get("IGGY_CONFIG_PATH").map(String::as_str),
            Some("/target/config.toml")
        );
        assert_eq!(
            envs.get("IGGY_SYSTEM_PATH").map(String::as_str),
            Some("/source/system")
        );
        assert_eq!(
            envs.get("IGGY_METADATA_JOURNAL_SLOTS").map(String::as_str),
            Some("512")
        );
        assert_eq!(
            envs.get("IGGY_PATH").map(String::as_str),
            Some(server.data_path().to_str().unwrap())
        );
        assert!(!envs.contains_key("IGGY_HTTP_ENABLED"));
    }

    #[test]
    fn given_restarts_when_captures_are_truncated_should_preserve_each_incarnation() {
        let directory = tempdir().unwrap();
        let stdout_path = directory.path().join("stdout.log");
        let stderr_path = directory.path().join("stderr.log");
        let incarnations: [(&[u8], &[u8]); 2] = [
            (b"first stdout\xff", b"first stderr\xfe"),
            (b"second stdout", b"second stderr"),
        ];

        for (incarnation, (stdout, stderr)) in incarnations.iter().enumerate() {
            fs::write(&stdout_path, stdout).unwrap();
            fs::write(&stderr_path, stderr).unwrap();
            let archive_dir = directory.path().join(format!("incarnation_{incarnation}"));
            archive_log_files(&stdout_path, &stderr_path, &archive_dir).unwrap();
            fs::write(&stdout_path, []).unwrap();
            fs::write(&stderr_path, []).unwrap();
        }

        for (incarnation, (stdout, stderr)) in incarnations.iter().enumerate() {
            let archive_dir = directory.path().join(format!("incarnation_{incarnation}"));
            assert_eq!(fs::read(archive_dir.join("stdout.log")).unwrap(), *stdout);
            assert_eq!(fs::read(archive_dir.join("stderr.log")).unwrap(), *stderr);
        }
        assert_eq!(fs::read(&stdout_path).unwrap(), [] as [u8; 0]);
        assert_eq!(fs::read(&stderr_path).unwrap(), [] as [u8; 0]);
    }

    #[test]
    fn given_existing_archive_when_archiving_should_fail_without_overwriting_evidence() {
        let directory = tempdir().unwrap();
        let stdout_path = directory.path().join("stdout.log");
        let stderr_path = directory.path().join("stderr.log");
        let archive_dir = directory.path().join("incarnation_0");
        fs::write(&stdout_path, b"original stdout").unwrap();
        fs::write(&stderr_path, b"original stderr").unwrap();
        archive_log_files(&stdout_path, &stderr_path, &archive_dir).unwrap();
        fs::write(&stdout_path, b"new stdout").unwrap();

        let error = archive_log_files(&stdout_path, &stderr_path, &archive_dir).unwrap_err();
        assert!(matches!(
            error,
            TestBinaryError::FileSystemError { path, source }
                if path == archive_dir && source.kind() == ErrorKind::AlreadyExists
        ));
        assert_eq!(
            fs::read(archive_dir.join("stdout.log")).unwrap(),
            b"original stdout"
        );
        assert_eq!(fs::read(&stdout_path).unwrap(), b"new stdout");
    }

    #[test]
    fn given_large_capture_when_concise_failure_requested_should_show_path_and_bounded_tail() {
        let directory = tempdir().unwrap();
        let path = directory.path().join("stdout.log");
        let mut contents = "older output\n".repeat(1000);
        for line in 0..FAILURE_LOG_TAIL_LINES {
            writeln!(contents, "tail {line}").unwrap();
        }
        fs::write(&path, &contents).unwrap();

        let (concise, _) = failure_logs(Some(&path), None, false);
        assert!(concise.starts_with(&format!("{} (tail):\n", path.display())));
        assert!(!concise.contains("older output"));
        assert_eq!(concise.lines().count(), FAILURE_LOG_TAIL_LINES + 1);
        assert!(concise.ends_with(&format!("tail {}", FAILURE_LOG_TAIL_LINES - 1)));

        let (complete, _) = failure_logs(Some(&path), None, true);
        assert_eq!(complete, contents);
    }
}
