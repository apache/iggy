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

//! End-to-end tests driving **real Kafka clients** against the gateway.
//!
//! Every other suite in this crate hand-builds wire frames, which cannot catch a client
//! compatibility problem by construction. One already slipped through that way: advertising
//! `SaslHandshake` from v1 rather than v0 passed every hand-built test and made librdkafka report
//! "SASL Handshake not supported by broker" before it sent anything. These tests exist so that
//! class of bug fails in CI instead of during manual testing.
//!
//! The stack is real on all three sides: a spawned `iggy-server` process, the gateway in-process
//! with a real `IggyAuthenticator`, and a client from a container. They automate categories S and T
//! of `docs/MANUAL_TESTING.md`, and tests G9 to G11.
//!
//! The Fetch tests swap the authenticator for a bridge: kcat writes records through Produce, and
//! kcat and the Java consumer read them back through Fetch. The group tests run Java consumers in
//! one group across a gateway restart and a member leaving.
//!
//! Prerequisites are Docker, an already-built `iggy-server`, and a host JDK (`javac`) for the
//! probes in `tests/java`. Missing any skips, the way the wire-fixture suites do, unless
//! `KAFKA_E2E_REQUIRED=1` is set, which turns a skip into a failure so a broken CI step cannot
//! leave these silently green.
#![expect(
    clippy::expect_used,
    clippy::let_underscore_must_use,
    clippy::let_underscore_untyped,
    clippy::panic,
    clippy::shadow_unrelated,
    clippy::unwrap_used,
    unused_results,
    reason = "test code stops at the first broken assumption, discards the results that it does \
              not assert on and reuses names from one step to the next"
)]

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{BufRead, BufReader, Read};
use std::mem::offset_of;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, mpsc};
use std::time::{Duration, Instant};

use iggy::prelude::IggyTimestamp;
use iggy_binary_protocol::consensus::{HEADER_SIZE, Operation, RequestHeader};
use secrecy::SecretString;
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::broadcast;
use tokio::task::JoinHandle;

use iggy_gateway_kafka::auth::IggyAuthenticator;
use iggy_gateway_kafka::bridge::{
    DEFAULT_FETCH_SLOTS, DEFAULT_MAX_MESSAGE_SIZE, DEFAULT_RECORD_WAITS, IggyBridge,
    IggyBridgeConfig, IggyTls, KnownNodes, ProduceSessionLimits, SignIns, TopicDefaults,
    TopicMapping,
};
use iggy_gateway_kafka::listener::{ListenerConfig, SecurityProtocol, parse_brokers};
use iggy_gateway_kafka::protocol::auto_topic_creation::AutoTopicCreationConfig;
use iggy_gateway_kafka::server::{BoundListener, bind_listener};
use iggy_gateway_kafka::{CoordinatorLog, GatewayConfig, KafkaGateway};

#[path = "common/certs.rs"]
mod certs;
#[path = "common/codec.rs"]
mod codec;
#[path = "common/gateways.rs"]
mod gateways;
#[path = "common/server.rs"]
mod server;
#[path = "common/tcp.rs"]
mod tcp;
#[path = "common/wire.rs"]
mod wire;

use certs::{Issued, TestPki};
use iggy_gateway_kafka::tls::{ClientAuth, TlsConfig};
use server::{spawn_gateway as spawn_listeners, spawn_test_server_with_authenticator};

#[path = "kafka_client_e2e_tests/admin_tools.rs"]
mod admin_tools;
#[path = "kafka_client_e2e_tests/client_versions.rs"]
mod client_versions;
#[path = "kafka_client_e2e_tests/failover.rs"]
mod failover;
#[path = "kafka_client_e2e_tests/groups.rs"]
mod groups;
#[path = "kafka_client_e2e_tests/kcat_records.rs"]
mod kcat_records;
#[path = "kafka_client_e2e_tests/offsets_for_times.rs"]
mod offsets_for_times;
#[path = "kafka_client_e2e_tests/sasl.rs"]
mod sasl;
#[path = "kafka_client_e2e_tests/stalls.rs"]
mod stalls;
#[path = "kafka_client_e2e_tests/tls.rs"]
mod tls;

const KCAT_IMAGE: &str = "edenhill/kcat:1.7.1";
/// The newest Kafka release: the Java tools of every test that names no other image.
const KAFKA_IMAGE: &str = "apache/kafka:4.4.0";
/// The oldest Kafka 4 release, for the one test that runs both ends of the Kafka 4 range.
const KAFKA_4_0_IMAGE: &str = "apache/kafka:4.0.2";
/// The newest Kafka 3 release, for the one test of a Kafka 3 client.
const KAFKA_3_9_IMAGE: &str = "apache/kafka:3.9.2";

const ROOT_USER: &str = "iggy";
const ROOT_PASSWORD: &str = "iggy";
/// Password for every non-root principal these tests create.
const USER_PASSWORD: &str = "s3cretpass";
/// The topic the bridged tests write to and read from. It has one partition.
const TOPIC: &str = "orders";
/// What the bridged tests write, as `(key, value)`, and read back in this order.
const RECORDS: [(&str, &str); 3] = [("k1", "alpha"), ("k2", "beta"), ("k3", "gamma")];

/// Budget for `iggy-server` to start listening. Generous: it is a cold process start, and a debug
/// build on a loaded machine is not quick.
const SERVER_READY_TIMEOUT: Duration = Duration::from_secs(45);

/// Wall-clock cap on one client container. The ACL test runs five in a row inside nextest's 300s
/// kill budget, so a single wedged client must fail on its own terms, well before that budget
/// kills the test and hides which step hung.
const CLIENT_RUN_TIMEOUT: &str = "45s";

/// Per-request and per-call budget for the Java admin tools. Their defaults (30s and 60s) let one
/// unanswered request eat most of `CLIENT_RUN_TIMEOUT` retrying.
const JAVA_CLIENT_TIMEOUT_MS: u32 = 10_000;

/// Cap on a client left running, enforced by `timeout` inside its container. Longer than
/// `CLIENT_RUN_TIMEOUT`, because a group member lives through several rebalances.
const RUNNING_CLIENT_TIMEOUT: &str = "120s";

/// How long a test waits for the next line it expects from a running client.
const CLIENT_EVENT_TIMEOUT: Duration = Duration::from_secs(60);

/// Above the gateway's 25s shutdown drain.
const GATEWAY_STOP_TIMEOUT: Duration = Duration::from_secs(30);

/// Numbers running client containers, so their names differ within one test process.
static NEXT_CONTAINER: AtomicUsize = AtomicUsize::new(0);

/// Reports why the suite cannot run, and whether that is fatal.
///
/// Returns `true` when the caller should skip. `KAFKA_E2E_REQUIRED=1` makes it panic instead, so a
/// CI job that means to run these fails loudly rather than reporting a pass over zero assertions.
fn skip(reason: &str) -> bool {
    assert!(
        std::env::var("KAFKA_E2E_REQUIRED").as_deref() != Ok("1"),
        "KAFKA_E2E_REQUIRED=1 but the suite cannot run: {reason}"
    );
    eprintln!("skipping real-client end-to-end test: {reason}");
    true
}

fn docker_missing() -> bool {
    let available = Command::new("docker")
        .arg("info")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|status| status.success());
    if available {
        false
    } else {
        skip("docker is unavailable")
    }
}

/// Whether `image` is already in the local Docker store.
///
/// Containers run with `--pull never`, so a missing image would otherwise surface as a client that
/// failed to start, reported against whichever feature that test happened to cover.
/// Whether this host can run `run_client` at all.
///
/// `run_client` depends on two things outside Docker: `--network host` reaching the host's
/// loopback, which only Linux does, and GNU `timeout` with `--kill-after`, which macOS lacks. A
/// host without either would get past `stack` and then panic inside `expect_ran` or the spawn
/// itself, reading as a gateway failure rather than a missing prerequisite.
fn host_unsupported() -> bool {
    if !cfg!(target_os = "linux") {
        return skip("`docker run --network host` reaches the host loopback only on Linux");
    }
    let gnu_timeout = Command::new("timeout")
        .args(["--kill-after=1s", "1s", "true"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|status| status.success());
    if gnu_timeout {
        false
    } else {
        skip("GNU `timeout` with `--kill-after` is unavailable")
    }
}

fn image_present(image: &str) -> bool {
    Command::new("docker")
        .args(["image", "inspect", image])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|status| status.success())
}

/// Locates the already-built `iggy-server` in a parent directory of this test binary. Does not
/// build it. Cargo puts final binaries in `target/<profile>/` and test binaries below it, at a
/// depth that changes between cargo versions, so every parent is checked.
fn iggy_server_binary() -> Option<PathBuf> {
    let binary = format!("iggy-server{}", std::env::consts::EXE_SUFFIX);
    std::env::current_exe()
        .ok()?
        .ancestors()
        .map(|dir| dir.join(&binary))
        .find(|candidate| candidate.is_file())
}

/// Outcome of waiting for the spawned server to come up.
enum Ready {
    Listening,
    /// The process exited before it bound, carrying its status.
    Exited(String),
    TimedOut,
}

/// A spawned `iggy-server`, killed on drop.
///
/// The environment recipe mirrors `bridge_iggy_integration_tests.rs`, which explains each setting:
/// the other listeners are off so concurrently spawned servers do not fight over their fixed
/// ports, and the shard pool is capped so a spawned server does not size itself to the whole
/// machine against unrelated packages' tests in the same run.
struct TestServer {
    child: Child,
    address: String,
    http_address: String,
    _data_dir: tempfile::TempDir,
}

impl TestServer {
    fn spawn() -> Result<Self, String> {
        let Some(binary) = iggy_server_binary() else {
            return Err(
                "iggy-server is not built; run `cargo build --bin iggy-server` first".to_string(),
            );
        };
        let data_dir = tempfile::tempdir().expect("create server data dir");
        let port = free_port();
        let address = format!("127.0.0.1:{port}");
        let http_address = format!("127.0.0.1:{}", free_port());

        let child = Command::new(binary)
            .arg("--fresh")
            .env("IGGY_PATH", data_dir.path().display().to_string())
            .env("IGGY_TCP_ADDRESS", &address)
            // Left on, unlike the sibling suite: the three-principal procedure creates its
            // non-root users over the HTTP API, which is the only administrative surface reachable
            // from a test without pulling in the SDK.
            .env("IGGY_HTTP_ENABLED", "true")
            .env("IGGY_HTTP_ADDRESS", &http_address)
            .env("IGGY_QUIC_ENABLED", "false")
            .env("IGGY_WEBSOCKET_ENABLED", "false")
            .env("IGGY_SHARDING_PIN_CORES", "false")
            .env("IGGY_SHARDING_CPU_ALLOCATION", "0..4")
            .env("IGGY_ROOT_USERNAME", ROOT_USER)
            .env("IGGY_ROOT_PASSWORD", ROOT_PASSWORD)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn iggy-server");

        let mut server = Self {
            child,
            address,
            http_address,
            _data_dir: data_dir,
        };
        match server.wait_ready() {
            Ready::Listening => Ok(server),
            Ready::Exited(status) => Err(format!(
                "iggy-server exited during startup with {status}; its output is suppressed, so \
                 rerun it by hand with the same environment to see why"
            )),
            Ready::TimedOut => Err(format!(
                "iggy-server never bound {} within {SERVER_READY_TIMEOUT:?}",
                server.address
            )),
        }
    }

    fn wait_ready(&mut self) -> Ready {
        let deadline = Instant::now() + SERVER_READY_TIMEOUT;
        while Instant::now() < deadline {
            // Both listeners, not just the data one: the server binds HTTP after TCP, so probing
            // TCP alone declares readiness while the provisioning calls that follow would still
            // be refused.
            if std::net::TcpStream::connect(&self.address).is_ok()
                && std::net::TcpStream::connect(&self.http_address).is_ok()
            {
                return Ready::Listening;
            }
            // Without this a server that dies at boot burns the whole budget and is then reported
            // as a timeout, which sends the reader looking at the wrong thing entirely.
            if let Ok(Some(status)) = self.child.try_wait() {
                return Ready::Exited(status.to_string());
            }
            std::thread::sleep(Duration::from_millis(200));
        }
        Ready::TimedOut
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Binds an ephemeral port and releases it, so the server can take it.
///
/// A window exists between release and rebind. Acceptable here because this suite is serialized
/// into its own nextest group, so nothing else in it is drawing ports concurrently.
fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    listener.local_addr().expect("local addr").port()
}

/// Starts the gateway with SASL on, verifying credentials against `iggy_address`.
async fn spawn_gateway(iggy_address: &str) -> SocketAddr {
    let config = GatewayConfig {
        listeners: vec![ListenerConfig::new(
            SecurityProtocol::SaslPlaintext,
            "127.0.0.1:0",
        )],
        ..GatewayConfig::default()
    };
    let authenticator = Arc::new(IggyAuthenticator::new(iggy_address.to_string()));
    let (addr, shutdown) = spawn_test_server_with_authenticator(config, authenticator).await;
    // Held for the test's lifetime: dropping the sender shuts the gateway down mid-exchange.
    std::mem::forget(shutdown);
    addr
}

/// Starts the gateway with a bridge to `server` and SASL off. Creates `TOPIC` first, because
/// neither Produce nor Fetch creates one.
async fn spawn_bridged_gateway(server: &TestServer) -> SocketAddr {
    let gateway = start_bridged_gateway(server, &[(TOPIC, 1)]).await;
    // Held for the test's lifetime: dropping the sender shuts the gateway down mid-exchange.
    std::mem::forget(gateway.shutdown);
    gateway.addr
}

/// A bridged gateway the test holds. Dropping it shuts the gateway down.
struct BridgedGateway {
    addr: SocketAddr,
    shutdown: broadcast::Sender<()>,
    task: JoinHandle<()>,
}

impl BridgedGateway {
    /// Shuts the gateway down and waits until it has stopped, so a test can start a new one in
    /// its place.
    async fn stop(self) {
        drop(self.shutdown);
        tokio::time::timeout(GATEWAY_STOP_TIMEOUT, self.task)
            .await
            .expect("the gateway stops within its shutdown drain")
            .expect("the gateway task does not panic");
    }
}

/// As [`spawn_bridged_gateway`], creating each `(topic, partitions)` first.
async fn start_bridged_gateway(server: &TestServer, topics: &[(&str, u32)]) -> BridgedGateway {
    start_bridged_gateway_with(server, topics, GatewayConfig::default()).await
}

/// [`start_bridged_gateway`] with `gateway_config` instead of the defaults. Its listeners are
/// replaced by one plaintext listener on an ephemeral port.
async fn start_bridged_gateway_with(
    server: &TestServer,
    topics: &[(&str, u32)],
    gateway_config: GatewayConfig,
) -> BridgedGateway {
    start_gateway(server, topics, false, gateway_config).await
}

/// A bridge to `server` as the root user, with the default topic mapping.
async fn root_bridge(server: &TestServer) -> IggyBridge {
    let config = IggyBridgeConfig {
        address: server.address.clone(),
        username: ROOT_USER.to_string(),
        password: SecretString::from(ROOT_PASSWORD.to_string()),
        topic_mapping: TopicMapping::new("kafka".to_string(), HashMap::new())
            .expect("the default mapping is valid"),
        max_message_size: DEFAULT_MAX_MESSAGE_SIZE,
        fetch_slots: DEFAULT_FETCH_SLOTS,
        record_waits: DEFAULT_RECORD_WAITS,
        tls: IggyTls::default(),
        ipc: true,
        ipc_name: String::new(),
        produce_sessions: ProduceSessionLimits::default(),
        idempotent_producers: true,
        nodes: KnownNodes::default(),
        sign_ins: SignIns::default(),
        topic_defaults: TopicDefaults::default(),
    };
    IggyBridge::connect(config)
        .await
        .expect("the bridge connects to a ready server")
}

/// A bridged gateway on `gateway_config`, with SASL on when `sasl` is set, creating each
/// `(topic, partitions)` first. Its listeners are replaced by one on an ephemeral port.
async fn start_gateway(
    server: &TestServer,
    topics: &[(&str, u32)],
    sasl: bool,
    gateway_config: GatewayConfig,
) -> BridgedGateway {
    let bridge = root_bridge(server).await;
    for &(topic, partitions) in topics {
        bridge
            .ensure_stream_and_topic(topic, partitions)
            .await
            .expect("create the topic");
    }
    let listener = bind_listener("127.0.0.1:0").expect("bind ephemeral port");
    let addr = listener.local_addr().expect("local addr");
    let protocol = if sasl {
        SecurityProtocol::SaslPlaintext
    } else {
        SecurityProtocol::Plaintext
    };
    let listener = BoundListener::new(ListenerConfig::new(protocol, addr.to_string()), listener);
    let mut gateway = KafkaGateway::new(gateway_config).with_bridge(Some(Arc::new(bridge)));
    if sasl {
        gateway =
            gateway.with_authenticator(Arc::new(IggyAuthenticator::new(server.address.clone())));
    }
    let (shutdown, receiver) = broadcast::channel(1);
    let task = tokio::spawn(async move {
        let _ = gateway.run(vec![listener], receiver).await;
    });
    BridgedGateway {
        addr,
        shutdown,
        task,
    }
}

/// Runs a container against the host network and returns its combined output.
///
/// `--network host` is what lets a containerised client reach a gateway bound to the host's
/// loopback. It is Linux-specific, which matches where CI runs.
///
/// This blocks the calling thread for the life of the container, which is why every test here uses
/// a multi-threaded runtime: the gateway runs as a spawned task, and on the single-threaded runtime
/// `#[tokio::test]` gives by default, this call would starve it and nothing would ever listen.
///
/// `--pull never` keeps a registry download out of the test's time budget: images are pulled up
/// front, and `stack` skips when they are absent. `timeout` bounds the run itself, and a run it
/// cuts short exits non-zero, so `expect_ran` reports it rather than asserting over partial output.
fn run_client(image: &str, args: &[&str], mounts: &[(&str, &str)]) -> ClientRun {
    let mut command = Command::new("timeout");
    command.args(["--kill-after=10s", CLIENT_RUN_TIMEOUT]);
    command.args([
        "docker",
        "run",
        "--rm",
        "--pull",
        "never",
        "--network",
        "host",
    ]);
    for (host, guest) in mounts {
        command.args(["-v", &format!("{host}:{guest}:ro")]);
    }
    command.arg(image).args(args);
    let output = command.output().expect("run client container");
    ClientRun {
        succeeded: output.status.success(),
        text: format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        ),
    }
}

/// What a client container produced, and whether it ran at all.
///
/// The exit status is carried deliberately. Every negative assertion in this suite is of the form
/// "the output does not contain X", and a container that never started produces output satisfying
/// all of them. Without this a wrong image tag, a malformed config or a Docker failure reads as a
/// passing test.
struct ClientRun {
    succeeded: bool,
    text: String,
}

impl ClientRun {
    /// Asserts the client itself ran, then hands back its output for content assertions.
    fn expect_ran(self, what: &str) -> String {
        assert!(
            self.succeeded,
            "{what}: the client container failed to run, so any assertion about its output would \
             be meaningless. Output: {}",
            self.text
        );
        self.text
    }

    /// For the cases where the client is *expected* to fail, so only the output matters.
    fn text(self) -> String {
        self.text
    }
}

/// A client container left running, so the test can act while it runs. `run_client` returns only
/// after its container exits.
///
/// Lines arrive over a channel as the client prints them. Dropping this removes the container,
/// which `--rm` does not do while a client outlives a failed assertion. The `timeout` inside the
/// container bounds it if this process dies before it can drop.
struct RunningClient {
    container: String,
    process: Child,
    lines: mpsc::Receiver<String>,
    output: Vec<String>,
}

impl RunningClient {
    fn start(image: &str, args: &[&str]) -> Self {
        let container = format!(
            "iggy-kafka-e2e-{}-{}",
            std::process::id(),
            NEXT_CONTAINER.fetch_add(1, Ordering::Relaxed)
        );
        let mut process = Command::new("docker")
            .args([
                "run",
                "--rm",
                "--pull",
                "never",
                "--network",
                "host",
                "--name",
            ])
            .arg(&container)
            .arg(image)
            .args(["timeout", "--kill-after=10s", RUNNING_CLIENT_TIMEOUT])
            .args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("start client container");
        let (sender, lines) = mpsc::channel();
        forward_lines(
            process.stdout.take().expect("stdout is piped"),
            sender.clone(),
        );
        forward_lines(process.stderr.take().expect("stderr is piped"), sender);
        Self {
            container,
            process,
            lines,
            output: Vec::new(),
        }
    }

    /// Reads output until `found` returns a value for a line, and returns that value. Fails the
    /// test if the client exits first or `CLIENT_EVENT_TIMEOUT` passes.
    fn wait_for<T>(&mut self, what: &str, mut found: impl FnMut(&str) -> Option<T>) -> T {
        let deadline = Instant::now() + CLIENT_EVENT_TIMEOUT;
        loop {
            let Some(line) = self.next_line(what, deadline) else {
                panic!(
                    "{what}: the client exited first. Output:\n{}",
                    self.output.join("\n")
                );
            };
            if let Some(value) = found(&line) {
                return value;
            }
        }
    }

    /// Waits for the client to exit on its own, checks that it succeeded, and returns every line
    /// it printed.
    fn wait_exit(mut self, what: &str) -> Vec<String> {
        let deadline = Instant::now() + CLIENT_EVENT_TIMEOUT;
        while self.next_line(what, deadline).is_some() {}
        let status = self.process.wait().expect("wait for the client container");
        assert!(
            status.success(),
            "{what}: the client container exited with {status}. Output:\n{}",
            self.output.join("\n")
        );
        std::mem::take(&mut self.output)
    }

    /// The next line the client prints, also kept in `output`, or `None` once it has exited and
    /// every line was read. Fails the test at `deadline`.
    fn next_line(&mut self, what: &str, deadline: Instant) -> Option<String> {
        match self
            .lines
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
        {
            Ok(line) => {
                self.output.push(line.clone());
                Some(line)
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => None,
            Err(mpsc::RecvTimeoutError::Timeout) => panic!(
                "{what}: nothing within {CLIENT_EVENT_TIMEOUT:?}. Output:\n{}",
                self.output.join("\n")
            ),
        }
    }
}

impl Drop for RunningClient {
    fn drop(&mut self) {
        // After a clean exit `--rm` has already removed it, and this fails harmlessly.
        let _ = Command::new("docker")
            .args(["rm", "--force"])
            .arg(&self.container)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

/// Sends each line of `pipe` over `sender`, on a thread of its own, until either end closes.
fn forward_lines(pipe: impl Read + Send + 'static, sender: mpsc::Sender<String>) {
    std::thread::spawn(move || {
        for line in BufReader::new(pipe).lines().map_while(Result::ok) {
            if sender.send(line).is_err() {
                break;
            }
        }
    });
}

fn kcat(addr: SocketAddr, username: &str, password: &str, mechanism: &str) -> ClientRun {
    run_client(
        KCAT_IMAGE,
        &[
            "-b",
            &addr.to_string(),
            "-X",
            "security.protocol=SASL_PLAINTEXT",
            "-X",
            &format!("sasl.mechanisms={mechanism}"),
            "-X",
            &format!("sasl.username={username}"),
            "-X",
            &format!("sasl.password={password}"),
            "-L",
        ],
        &[],
    )
}

/// Creates an Iggy user over the HTTP API with the given global permissions.
///
/// The spec's three-principal procedure needs non-root accounts, and root holds every flag, so a
/// suite that only ever authenticates as root checks neither the inheritance projection nor the
/// empty view against a real client.
fn create_user(http: &str, token: &str, username: &str, permissions: &str) {
    let body = format!(
        r#"{{"username":"{username}","password":"{USER_PASSWORD}","status":"active","permissions":{permissions}}}"#
    );
    let status = Command::new("curl")
        .args([
            "-s",
            "-o",
            "/dev/null",
            "-w",
            "%{http_code}",
            "-X",
            "POST",
            &format!("http://{http}/users"),
            "-H",
            &format!("Authorization: Bearer {token}"),
            "-H",
            "Content-Type: application/json",
            "-d",
            &body,
        ])
        .output()
        .expect("create user");
    let code = String::from_utf8_lossy(&status.stdout).to_string();
    assert!(
        code.starts_with('2'),
        "creating {username} returned HTTP {code}"
    );
}

/// Logs in as root over HTTP and returns the bearer token.
fn root_token(http: &str) -> String {
    let output = Command::new("curl")
        .args([
            "-s",
            "-X",
            "POST",
            &format!("http://{http}/users/login"),
            "-H",
            "Content-Type: application/json",
            "-d",
            &format!(r#"{{"username":"{ROOT_USER}","password":"{ROOT_PASSWORD}"}}"#),
        ])
        .output()
        .expect("root login");
    let body = String::from_utf8_lossy(&output.stdout);
    // Avoids a JSON dependency for one field: the token is the value after this key.
    let key = "\"token\":\"";
    let start = body.find(key).expect("login response carries a token") + key.len();
    let end = start + body[start..].find('"').expect("token is terminated");
    body[start..end].to_string()
}

/// Writes a JAAS client config for the Java tools and returns its path, kept alive by the handle.
fn java_client_config(username: &str, password: &str) -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().expect("create config dir");
    let path = dir.path().join("client.properties");
    std::fs::write(
        &path,
        format!(
            "security.protocol=SASL_PLAINTEXT\n\
             sasl.mechanism=PLAIN\n\
             sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required \
             username=\"{username}\" password=\"{password}\";\n\
             request.timeout.ms={JAVA_CLIENT_TIMEOUT_MS}\n\
             default.api.timeout.ms={JAVA_CLIENT_TIMEOUT_MS}\n"
        ),
    )
    .expect("write client config");
    (dir, path)
}

/// Runs `command` under the same GNU `timeout` bound as [`run_client`].
fn output_bounded(command: &[&str], what: &str) -> std::process::Output {
    Command::new("timeout")
        .args(["--kill-after=10s", CLIENT_RUN_TIMEOUT])
        .args(command)
        .output()
        .unwrap_or_else(|error| panic!("run {what}: {error}"))
}

/// Compiles `tests/java/<class>.java` against the `kafka-clients` jar of the client image, into a
/// directory the client container mounts. `None`, after reporting why, when there is no JDK.
fn compile_probe(class: &str) -> Option<tempfile::TempDir> {
    let javac = Command::new("javac")
        .arg("-version")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|status| status.success());
    if !javac {
        skip(&format!("javac is unavailable, so {class} cannot be built"));
        return None;
    }
    let dir = tempfile::tempdir().expect("create probe dir");
    let jar = dir.path().join("kafka-clients.jar");
    let (_, kafka_version) = KAFKA_IMAGE
        .rsplit_once(':')
        .expect("the client image is pinned to a version tag");
    let image_jar = format!("/opt/kafka/libs/kafka-clients-{kafka_version}.jar");
    let extracted = output_bounded(
        &[
            "docker",
            "run",
            "--rm",
            "--pull",
            "never",
            "--entrypoint",
            "cat",
            KAFKA_IMAGE,
            &image_jar,
        ],
        "kafka-clients extraction",
    );
    assert!(
        extracted.status.success(),
        "extracting {image_jar} failed: {}",
        String::from_utf8_lossy(&extracted.stderr)
    );
    std::fs::write(&jar, extracted.stdout).expect("write kafka-clients jar");
    let source = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!("tests/java/{class}.java"));
    let (jar, out, source) = (
        jar.to_str().expect("jar path is utf-8"),
        dir.path().to_str().expect("probe dir is utf-8"),
        source.to_str().expect("probe source path is utf-8"),
    );
    let compiled = output_bounded(
        &["javac", "--release", "17", "-cp", jar, "-d", out, source],
        "javac",
    );
    assert!(
        compiled.status.success(),
        "javac failed: {}",
        String::from_utf8_lossy(&compiled.stderr)
    );
    Some(dir)
}

/// Brings up a server and a gateway, or reports why it could not.
async fn stack() -> Option<(TestServer, SocketAddr)> {
    let server = ready_server()?;
    let gateway = spawn_gateway(&server.address).await;
    Some((server, gateway))
}

/// As [`stack`], with a bridged gateway and SASL off.
async fn bridged_stack() -> Option<(TestServer, SocketAddr)> {
    let server = ready_server()?;
    let gateway = spawn_bridged_gateway(&server).await;
    Some((server, gateway))
}

/// Brings up a server once every prerequisite holds, or reports why it could not.
fn ready_server() -> Option<TestServer> {
    if host_unsupported() || docker_missing() {
        return None;
    }
    if let Some(image) = [KCAT_IMAGE, KAFKA_IMAGE]
        .into_iter()
        .find(|image| !image_present(image))
    {
        skip(&format!(
            "client image {image} is not pulled; run `docker pull {image}`"
        ));
        return None;
    }
    match TestServer::spawn() {
        Ok(server) => Some(server),
        Err(reason) => {
            skip(&reason);
            None
        }
    }
}

/// Writes `records` to partition 0 of `TOPIC` through the gateway, with kcat's producer and one
/// header on each record.
fn produce_with_kcat(gateway: SocketAddr, records: &[(&str, &str)]) {
    produce_to_partition(gateway, TOPIC, 0, records);
}

/// As [`produce_with_kcat`], to `partition` of `topic`.
fn produce_to_partition(
    gateway: SocketAddr,
    topic: &str,
    partition: u32,
    records: &[(&str, &str)],
) {
    kcat_produce(gateway, topic, partition, records, &[]).expect_ran("kcat produce");
}

/// Writes `records` to `partition` of `topic` with kcat's producer, one header on each record,
/// with `auth` prepended to kcat's arguments.
fn kcat_produce(
    gateway: SocketAddr,
    topic: &str,
    partition: u32,
    records: &[(&str, &str)],
    auth: &[String],
) -> ClientRun {
    let dir = tempfile::tempdir().expect("create records dir");
    let path = dir.path().join("records.txt");
    let lines: String = records
        .iter()
        .flat_map(|&(key, value)| [key, ":", value, "\n"])
        .collect();
    std::fs::write(&path, lines).expect("write records");
    let bootstrap = gateway.to_string();
    let partition = partition.to_string();
    let mut args: Vec<&str> = vec!["-b", &bootstrap];
    args.extend(auth.iter().map(String::as_str));
    args.extend([
        "-P",
        "-t",
        topic,
        "-p",
        &partition,
        "-K",
        ":",
        "-H",
        "trace=e2e",
        "-l",
        "/tmp/records.txt",
    ]);
    run_client(
        KCAT_IMAGE,
        &args,
        &[(
            path.to_str().expect("records path is utf-8"),
            "/tmp/records.txt",
        )],
    )
}

/// Splits `kafka-acls.sh --list` output into `(resource_type, operations)` per resource section.
///
/// Independent substring scans over the whole blob cannot tell which resource an operation belongs
/// to, so `READ on TOPIC` and `DESCRIBE on GROUP` satisfy an assertion meant to prove the reverse.
fn acl_sections(listing: &str) -> Vec<(String, Vec<String>)> {
    let mut sections: Vec<(String, Vec<String>)> = Vec::new();
    for line in listing.lines() {
        if let Some(rest) = line.split_once("resourceType=") {
            let resource = rest
                .1
                .split([',', ')'])
                .next()
                .unwrap_or_default()
                .trim()
                .to_string();
            sections.push((resource, Vec::new()));
        } else if let Some(rest) = line.split_once("operation=") {
            let operation = rest
                .1
                .split([',', ')'])
                .next()
                .unwrap_or_default()
                .trim()
                .to_string();
            if let Some(current) = sections.last_mut() {
                current.1.push(operation);
            }
        }
    }
    sections
}

/// Whether `listing` grants `operation` on `resource`, with the pairing actually checked.
fn grants(listing: &str, resource: &str, operation: &str) -> bool {
    acl_sections(listing)
        .iter()
        .any(|(kind, operations)| kind == resource && operations.iter().any(|op| op == operation))
}

/// The JSON event a verifiable consumer printed on `line`, if it is named `name`.
fn event(line: &str, name: &str) -> Option<Value> {
    let parsed: Value = serde_json::from_str(line).ok()?;
    (parsed["name"] == name).then_some(parsed)
}
