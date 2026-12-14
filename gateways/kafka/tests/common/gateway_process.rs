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

//! Real `iggy-gateway-kafka` process harness, mirroring `iggy_server.rs`'s `TestServer` for the
//! gateway binary itself. Every existing "e2e" suite in this crate drives `KafkaGateway::run`
//! in-process (`common/server.rs`), never the compiled binary an operator actually runs - this
//! type closes that gap for #3539's docker-compose-shaped end-to-end test.

#![allow(
    dead_code,
    reason = "each test target includes this file through `#[path]` and uses only part of it, \
              and an `expect` is unfulfilled in a target that uses all of it"
)]

use std::path::PathBuf;
use std::process::{Child, Command, Output};

use crate::iggy_server::{PortGuard, TestServer, graceful_kill, wait_for_listener};
use iggy_gateway_kafka::bridge::IggyBridgeConfig;
use std::env;

/// Locates the already-built `iggy-gateway-kafka` binary.
///
/// Unlike `iggy_server.rs`'s `iggy_server_binary()`, this does not need an ancestor walk from
/// `env::current_exe()`: that workaround exists because `iggy-server` lives in a *different*
/// package, where `CARGO_BIN_EXE_*` never resolves. `iggy-gateway-kafka` is this package's own
/// `[[bin]]` (`Cargo.toml`), so `CARGO_BIN_EXE_iggy-gateway-kafka` is set at compile time and
/// Cargo builds the binary itself before running this test - same pattern already used in
/// `gateways/kafka/tools/kafka-tool/tests/generate_cli_tests.rs`.
fn iggy_gateway_binary() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_iggy-gateway-kafka"))
}

pub struct TestGateway {
    child: Child,
    pub address: String,
    /// The endpoint of metrics, readiness and liveness, for a gateway from
    /// [`TestGateway::start_with_http`].
    pub http_address: Option<String>,
    _port_guard: PortGuard,
    _http_port_guard: Option<PortGuard>,
}

impl TestGateway {
    /// Spawns `iggy-gateway-kafka` with the bridge enabled against `server`, then blocks until
    /// its listener is ready or the startup budget is exhausted.
    pub async fn spawn(server: &TestServer) -> Self {
        let mut gateway = Self::start(&server.test_config());
        gateway.wait_ready().await;
        gateway
    }

    /// Starts `iggy-gateway-kafka` against the Iggy server that `config` names, which need not run
    /// yet. [`Self::wait_ready`] waits for its listener.
    pub fn start(config: &IggyBridgeConfig) -> Self {
        Self::start_configured(Some(config), None, &[])
    }

    /// [`Self::start`], with the HTTP endpoint of metrics, readiness and liveness on a port of its
    /// own (`IGGY_KAFKA_HTTP_ADDR`).
    pub fn start_with_http(config: &IggyBridgeConfig) -> Self {
        Self::start_with_http_env(config, &[])
    }

    /// [`Self::start_with_http`], with more `IGGY_KAFKA_*` variables.
    pub fn start_with_http_env(config: &IggyBridgeConfig, env: &[(&str, &str)]) -> Self {
        Self::start_configured(Some(config), Some(PortGuard::acquire()), env)
    }

    /// A gateway with the HTTP endpoint and the `IGGY_KAFKA_*` variables `env`, so without the
    /// bridge unless `env` enables it.
    pub fn start_with_env(env: &[(&str, &str)]) -> Self {
        Self::start_configured(None, Some(PortGuard::acquire()), env)
    }

    fn start_configured(
        config: Option<&IggyBridgeConfig>,
        http_port_guard: Option<PortGuard>,
        env: &[(&str, &str)],
    ) -> Self {
        let port_guard = PortGuard::acquire();
        let address = format!("127.0.0.1:{}", port_guard.port);
        let http_address = http_port_guard
            .as_ref()
            .map(|guard| format!("127.0.0.1:{}", guard.port));

        let mut command = Command::new(iggy_gateway_binary());
        // env_clear(): without it the child inherits this test process's full environment, and
        // the gateway's own reject_unknown_kafka_env_vars (main.rs) hard-fails startup on any
        // unrecognized inherited IGGY_KAFKA_* var - or, worse, a *recognized* one (say
        // IGGY_KAFKA_ADVERTISED_HOST, which this crate's own README/docker-compose.yml teach a
        // contributor to export) silently changes the spawned gateway's behavior out from under
        // this harness's assertions.
        command.env_clear();
        if let Some(llvm_profile_file) = env::var_os("LLVM_PROFILE_FILE") {
            command.env("LLVM_PROFILE_FILE", llvm_profile_file);
        }
        command.env("IGGY_KAFKA_BIND_ADDR", &address);
        match config {
            Some(config) => {
                command
                    .env("IGGY_KAFKA_BRIDGE_ENABLED", "true")
                    .env("IGGY_KAFKA_IGGY_ADDR", &config.address)
                    .env("IGGY_KAFKA_IGGY_USERNAME", &config.username)
                    .env(
                        "IGGY_KAFKA_IDEMPOTENT_PRODUCERS",
                        config.idempotent_producers.to_string(),
                    )
                    .env(
                        "IGGY_KAFKA_IGGY_PASSWORD",
                        secrecy::ExposeSecret::expose_secret(&config.password),
                    );
            }
            // The gateway turns the bridge on by default.
            None => {
                command.env("IGGY_KAFKA_BRIDGE_ENABLED", "false");
            }
        }
        if let Some(http_address) = &http_address {
            command.env("IGGY_KAFKA_HTTP_ADDR", http_address);
        }
        command.envs(env.iter().copied());
        let child = command.spawn().expect("spawn iggy-gateway-kafka");

        Self {
            child,
            address,
            http_address,
            _port_guard: port_guard,
            _http_port_guard: http_port_guard,
        }
    }

    /// Runs `iggy-gateway-kafka --check-ready` against this gateway's HTTP endpoint, the way a
    /// container health check does.
    pub fn check_ready(&self) -> Output {
        let http_address = self
            .http_address
            .as_deref()
            .expect("a gateway started with an HTTP endpoint");
        Command::new(iggy_gateway_binary())
            .env_clear()
            .env("IGGY_KAFKA_HTTP_ADDR", http_address)
            .arg("--check-ready")
            .output()
            .expect("run iggy-gateway-kafka --check-ready")
    }

    /// Sends SIGTERM, as an orchestrator does, and returns at once.
    #[expect(
        unsafe_code,
        reason = "`kill` takes no pointer, and the one caller, a readiness test, signals before \
                  anything reaps the child: it calls neither `wait_ready` nor `is_running` \
                  before, and `Drop` runs after"
    )]
    pub fn terminate(&mut self) {
        // Safety: the child has not been reaped: `Drop` is the only wait.
        unsafe {
            libc::kill(self.child.id() as libc::pid_t, libc::SIGTERM);
        }
    }

    /// Whether the process still runs.
    pub fn is_running(&mut self) -> bool {
        self.child
            .try_wait()
            .expect("poll iggy-gateway-kafka")
            .is_none()
    }

    /// Bare TCP connect poll, same rationale as `TestServer::wait_ready`: a full Kafka client
    /// handshake would pay retry overhead on every failed attempt. A connect slightly ahead of
    /// the gateway's own accept loop can't happen here - `main.rs` connects the bridge before
    /// binding the listener, so a successful connect already implies the bridge is up too.
    pub async fn wait_ready(&mut self) {
        wait_for_listener(&mut self.child, &self.address, "iggy-gateway-kafka").await;
    }
}

impl Drop for TestGateway {
    fn drop(&mut self) {
        graceful_kill(&mut self.child);
        let _ = self.child.wait();
    }
}
