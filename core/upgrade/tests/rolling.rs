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

//! Rolls three real voters of the built server through every restart order under the supervisor.

#![cfg(target_os = "linux")]
#![expect(
    clippy::expect_used,
    clippy::panic,
    reason = "a test fails loudly on a missing binary or a broken assumption"
)]

use iggy::prelude::{
    Client, Consumer, Durability, Identifier, IdentityInfo, IggyError, IggyExpiry, IggyMessage,
    MessageClient, Partitioning, PollOptions, PollingStrategy, StreamClient, StreamCreateOptions,
    StreamDetails, TcpClient, TcpClientConfig, TopicClient, TopicCreateOptions, TopicDetails,
    UserClient,
};
use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::fs;
use std::net::{SocketAddr, TcpListener};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tokio::time::{Instant, sleep};
use upgrade::assessment::{Assessment, AssessmentRequest, ControlProof, Supervision, assess};
use upgrade::catalog::{compiled_matrix, historical_identities};
use upgrade::cluster_control::{
    ClusterControl, ClusterEndpoint, Credentials, NodeHealth, SdkClusterControl,
};
use upgrade::ids::{DiskIncarnation, NodeSlot, PlanGeneration};
use upgrade::journal::ControlJournal;
use upgrade::matrix::{DeploymentProfile, StepMode};
use upgrade::release::{ActivationLevel, ReleaseIdentity, ReportedIdentity, WireRevision};
use upgrade::rolling::{
    RollProgress, RollingController, RollingError, RollingPlan, RollingPolicy, Survey,
    deployment_observation, rolling_plan, survey,
};
use upgrade::supervisor::{
    LocalExecutor, ProcessIdentity, ProcessState, SelectedExecutable, SlotExecutor, SlotLaunch,
    Supervisor, SupervisorError, digest_file,
};

const VOTERS: u8 = 3;
const ROOT: &str = "iggy";
const STREAM: &str = "rolling-stream";
const TOPIC: &str = "rolling-topic";
const PARTITION: u32 = 0;
const MESSAGES_PER_ROUND: u32 = 20;
const POLL: Duration = Duration::from_millis(200);
const BOOT_BUDGET: Duration = Duration::from_secs(120);
const STOP_GRACE: Duration = Duration::from_secs(30);
const TEXT_BUSY: i32 = 26;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn given_three_voters_of_one_build_when_rolling_every_order_should_return_each_to_service() {
    let server = server_executable();
    let mut cluster = Cluster::start(&server).await;
    let target = selected(&server);
    let journal = cluster.root.path().join("journal");
    send_round(&cluster, 0).await;
    let initial = survey(&cluster.control, &mut cluster.executor)
        .await
        .expect("survey");
    let initial_disks = disks(&initial);
    let mut boots: BTreeMap<NodeSlot, _> = initial
        .processes
        .iter()
        .map(|(slot, process)| (*slot, process.boot))
        .collect();

    for (round, order) in (1..).zip(orders()) {
        let surveyed = survey(&cluster.control, &mut cluster.executor)
            .await
            .expect("survey");
        let assessment = assessment(&surveyed, &target);
        let plan = rolling_plan(&surveyed, target.clone(), Some(order.clone())).expect("plan");
        let (journal, _) = ControlJournal::<RollingPlan>::open(&journal).expect("journal");
        let mut controller = RollingController::new(
            journal,
            cluster.control,
            cluster.executor,
            policy(),
            Supervision::ExclusiveLocal,
        );
        let _: PlanGeneration = controller.accept(plan, &assessment).expect("accept");

        let progress = controller.drive(false).await;

        let (_, control, executor) = controller.into_parts();
        cluster.control = control;
        cluster.executor = executor;
        assert_eq!(
            progress.expect("drive"),
            RollProgress::Completed,
            "order {order:?}"
        );
        let after = survey(&cluster.control, &mut cluster.executor)
            .await
            .expect("survey");
        assert_eq!(
            disks(&after),
            initial_disks,
            "order {order:?} kept every disk"
        );
        assert!(
            after
                .members
                .members
                .iter()
                .all(|member| member.health == NodeHealth::Ready),
            "order {order:?} left {:?}",
            after.members.members
        );
        for (slot, process) in &after.processes {
            assert_eq!(
                process.executable, target.digest,
                "{slot} runs the selected executable"
            );
            assert_ne!(
                Some(&process.boot),
                boots.get(slot),
                "{slot} restarted in order {order:?}"
            );
        }
        boots = after
            .processes
            .iter()
            .map(|(slot, process)| (*slot, process.boot))
            .collect();
        expect_messages(&cluster, round).await;
        send_round(&cluster, round).await;
    }
    expect_messages(&cluster, 7).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn given_an_incompatible_target_build_when_rolling_should_refuse_before_any_stop() {
    let server = server_executable();
    let mut cluster = Cluster::start(&server).await;
    let historical = historical_identities()
        .expect("catalog")
        .into_iter()
        .find(|identity| identity.key.wire == WireRevision(17))
        .expect("wire revision 17");
    let script = identity_script(cluster.root.path(), &historical);
    let target = selected(&script);
    let before = survey(&cluster.control, &mut cluster.executor)
        .await
        .expect("survey");
    let assessment = assessment(&before, &target);
    let plan = rolling_plan(&before, target, None).expect("plan");
    let (journal, _) =
        ControlJournal::<RollingPlan>::open(&cluster.root.path().join("journal")).expect("journal");
    let mut controller = RollingController::new(
        journal,
        cluster.control,
        cluster.executor,
        policy(),
        Supervision::ExclusiveLocal,
    );

    let refused = controller.accept(plan, &assessment);

    assert!(
        matches!(&refused, Err(RollingError::NotExecutable(explanation)) if explanation.explain().contains("no_route")),
        "{refused:?}"
    );
    assert!(
        controller.journal().state().plans.is_empty(),
        "the journal accepted no plan"
    );
    let (_, control, executor) = controller.into_parts();
    cluster.control = control;
    cluster.executor = executor;
    for process in before.processes.values() {
        assert_eq!(
            cluster.executor.probe(process).await.expect("probe"),
            ProcessState::Running,
            "{} was never stopped",
            process.slot
        );
    }
    let members = cluster.control.members().await.expect("members");
    assert_eq!(members.active_operation, None, "no window was opened");
}

/// Three supervised voters on their own disks.
struct Cluster {
    _reaper: Reaper,
    root: TempDir,
    clients: BTreeMap<NodeSlot, String>,
    control: SdkClusterControl,
    executor: LocalExecutor,
}

/// Kills every process that still uses one of the disks when dropped, also
/// when a test fails. Declared before the root so it runs first.
struct Reaper {
    launches: Vec<SlotLaunch>,
}

impl Cluster {
    async fn start(server: &Path) -> Self {
        let root = TempDir::new().expect("cluster root");
        let addresses = reserve_addresses();
        let launches: Vec<SlotLaunch> = (0..VOTERS)
            .map(|slot| launch(root.path(), &addresses, slot, server))
            .collect();
        let clients = (0..)
            .zip(&addresses)
            .map(|(slot, node)| (NodeSlot(slot), node.tcp.to_string()))
            .collect();
        let endpoints = addresses
            .iter()
            .zip(0..)
            .map(|(node, slot)| ClusterEndpoint {
                slot: NodeSlot(slot),
                tcp: node.tcp.to_string(),
                http: Some(format!("http://{}", node.http)),
                metrics_path: "/rolling-metrics".to_owned(),
            })
            .collect();
        let control = SdkClusterControl::new(
            endpoints,
            Credentials::new(ROOT.to_owned(), ROOT.to_owned()),
            Duration::from_secs(10),
        )
        .expect("control");
        let supervisor = Supervisor::new(launches.clone()).expect("supervisor");
        let mut cluster = Self {
            _reaper: Reaper { launches },
            root,
            clients,
            control,
            executor: LocalExecutor::new(supervisor, STOP_GRACE, POLL),
        };
        let digest = digest_file(server).expect("digest");
        for slot in (0..VOTERS).map(NodeSlot) {
            let _: ProcessIdentity = cluster
                .executor
                .supervisor_mut()
                .start(slot, server, digest)
                .expect("start a voter");
        }
        cluster.await_ready().await;
        cluster
    }

    async fn await_ready(&self) {
        let deadline = Instant::now() + BOOT_BUDGET;
        loop {
            if let Ok(members) = self.control.members().await
                && members.members.len() == usize::from(VOTERS)
                && members
                    .members
                    .iter()
                    .all(|member| member.health == NodeHealth::Ready)
            {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "the voters never became ready, see {}",
                self.root.path().display()
            );
            sleep(POLL).await;
        }
    }
}

impl Drop for Reaper {
    fn drop(&mut self) {
        let mut failures = Vec::new();
        match Supervisor::new(self.launches.clone()) {
            Ok(mut reaper) => {
                for launch in &self.launches {
                    for occupant in reaper.occupants(launch.slot).unwrap_or_default() {
                        let killed = reaper
                            .kill(&occupant)
                            .and_then(|_| reaper.wait_exit(&occupant, STOP_GRACE));
                        if !matches!(killed, Ok(true)) {
                            failures.push(format!(
                                "process {} of {}: {killed:?}",
                                occupant.pid.0, occupant.slot
                            ));
                        }
                    }
                }
            }
            Err(error) => failures.push(error.to_string()),
        }
        assert!(
            failures.is_empty() || std::thread::panicking(),
            "servers survived the test: {failures:?}"
        );
    }
}

struct NodeAddresses {
    tcp: SocketAddr,
    replica: SocketAddr,
    http: SocketAddr,
}

/// Free loopback ports, held together until every one is chosen.
fn reserve_addresses() -> Vec<NodeAddresses> {
    let listeners: Vec<TcpListener> = (0..usize::from(VOTERS) * 3)
        .map(|_| TcpListener::bind("127.0.0.1:0").expect("free port"))
        .collect();
    let ports: Vec<SocketAddr> = listeners
        .iter()
        .map(|listener| listener.local_addr().expect("port"))
        .collect();
    drop(listeners);
    ports
        .chunks(3)
        .map(|chunk| NodeAddresses {
            tcp: chunk[0],
            replica: chunk[1],
            http: chunk[2],
        })
        .collect()
}

/// The launch of `slot` with the cluster roster the integration harness builds.
fn launch(root: &Path, addresses: &[NodeAddresses], slot: u8, server: &Path) -> SlotLaunch {
    let data_directory = root.join(format!("node-{slot}"));
    fs::create_dir_all(&data_directory).expect("data directory");
    let own = &addresses[usize::from(slot)];
    let mut environment = BTreeMap::from([
        ("IGGY_CLUSTER_ENABLED".to_owned(), "true".to_owned()),
        ("IGGY_CLUSTER_NAME".to_owned(), "rolling".to_owned()),
        (
            "IGGY_MESSAGE_BUS_RECONNECT_PERIOD".to_owned(),
            "100ms".to_owned(),
        ),
        ("IGGY_PATH".to_owned(), data_directory.display().to_string()),
        ("IGGY_TCP_ADDRESS".to_owned(), own.tcp.to_string()),
        ("IGGY_HTTP_ADDRESS".to_owned(), own.http.to_string()),
        ("IGGY_HTTP_ENABLED".to_owned(), "true".to_owned()),
        (
            "IGGY_HTTP_METRICS_ENDPOINT".to_owned(),
            "/rolling-metrics".to_owned(),
        ),
        ("IGGY_QUIC_ENABLED".to_owned(), "false".to_owned()),
        ("IGGY_WEBSOCKET_ENABLED".to_owned(), "false".to_owned()),
        ("IGGY_ROOT_USERNAME".to_owned(), ROOT.to_owned()),
        ("IGGY_ROOT_PASSWORD".to_owned(), ROOT.to_owned()),
        ("IGGY_SHARDING_CPU_ALLOCATION".to_owned(), "2".to_owned()),
        ("IGGY_SHARDING_PIN_CORES".to_owned(), "false".to_owned()),
        ("IGGY_SHARD_RUNTIME_CAPACITY".to_owned(), "256".to_owned()),
    ]);
    for (index, node) in addresses.iter().enumerate() {
        let entries = [
            ("NAME", format!("node-{index}")),
            ("IP", "127.0.0.1".to_owned()),
            ("REPLICA_ID", index.to_string()),
            ("PORTS_TCP", node.tcp.port().to_string()),
            ("PORTS_TCP_REPLICA", node.replica.port().to_string()),
            ("PORTS_HTTP", node.http.port().to_string()),
        ];
        for (key, value) in entries {
            let _: Option<String> =
                environment.insert(format!("IGGY_CLUSTER_NODES_{index}_{key}"), value);
        }
    }
    SlotLaunch {
        slot: NodeSlot(slot),
        executable: server.to_path_buf(),
        data_directory: data_directory.clone(),
        configuration: None,
        arguments: vec!["--replica-id".to_owned(), slot.to_string()],
        environment,
        working_directory: data_directory,
        log_file: root.join(format!("node-{slot}.log")),
    }
}

/// Every order of the three slots.
fn orders() -> Vec<Vec<NodeSlot>> {
    [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ]
    .into_iter()
    .map(|order| order.into_iter().map(NodeSlot).collect())
    .collect()
}

const fn policy() -> RollingPolicy {
    RollingPolicy {
        poll_interval: POLL,
        stop_budget: Duration::from_secs(60),
        rejoin_budget: BOOT_BUDGET,
        request_budget: Duration::from_secs(30),
    }
}

fn selected(executable: &Path) -> SelectedExecutable {
    let identity = loop {
        match Supervisor::executable_identity(executable) {
            Err(SupervisorError::Spawn { source, .. })
                if source.raw_os_error() == Some(TEXT_BUSY) => {}
            other => break other.expect("build identity"),
        }
    };
    SelectedExecutable {
        path: identity.path,
        digest: identity.digest,
        identity: identity.release,
    }
}

fn assessment(survey: &Survey, target: &SelectedExecutable) -> Assessment {
    assess(
        &compiled_matrix().expect("catalog"),
        &AssessmentRequest {
            target: target.identity.key.clone(),
            profile: DeploymentProfile {
                replica_auth: false,
                activation_level: ActivationLevel(1),
                installed_client_protocols: BTreeSet::new(),
                accepted_modes: BTreeSet::from([StepMode::Rolling]),
            },
        },
        &deployment_observation(survey),
        &ControlProof {
            supervision: Supervision::ExclusiveLocal,
            restart_policies_disabled: true,
        },
    )
    .expect("assessment")
}

fn disks(survey: &Survey) -> BTreeMap<NodeSlot, DiskIncarnation> {
    survey
        .members
        .members
        .iter()
        .map(|member| (member.slot, member.disk))
        .collect()
}

/// A signed-in client of the current metadata primary.
async fn client(cluster: &Cluster) -> TcpClient {
    let deadline = Instant::now() + BOOT_BUDGET;
    loop {
        let address = cluster
            .control
            .members()
            .await
            .ok()
            .and_then(|members| cluster.clients.get(&members.observer).cloned());
        if let Some(address) = address {
            let client = TcpClient::create(Arc::new(TcpClientConfig {
                server_address: address,
                ..TcpClientConfig::default()
            }))
            .expect("client");
            if client.connect().await.is_ok() {
                let _: IdentityInfo = client.login_user(ROOT, ROOT).await.expect("login");
                return client;
            }
        }
        assert!(
            Instant::now() < deadline,
            "no metadata primary accepted a client"
        );
        sleep(POLL).await;
    }
}

/// Send round `round` of acknowledged messages, creating the topic first.
async fn send_round(cluster: &Cluster, round: u32) {
    let client = client(cluster).await;
    let stream = Identifier::named(STREAM).expect("stream");
    let topic = Identifier::named(TOPIC).expect("topic");
    if round == 0 {
        let _: StreamDetails = client
            .create_stream(STREAM, &StreamCreateOptions::default())
            .await
            .expect("create the stream");
        let options = TopicCreateOptions {
            partitions_count: Some(1),
            message_expiry: Some(IggyExpiry::NeverExpire),
            messages_required_to_save: Some(1),
            durability: Durability::Persisted,
            ..TopicCreateOptions::default()
        };
        let _: TopicDetails = client
            .create_topic(&stream, TOPIC, &options)
            .await
            .expect("create the topic");
    }
    let first = round * MESSAGES_PER_ROUND;
    let mut messages: Vec<IggyMessage> = (first..first + MESSAGES_PER_ROUND)
        .map(|index| IggyMessage::from_str(&format!("message-{index}")).expect("message"))
        .collect();
    let deadline = Instant::now() + BOOT_BUDGET;
    loop {
        match client
            .send_messages(
                &stream,
                &topic,
                &Partitioning::partition_id(PARTITION),
                &mut messages,
            )
            .await
        {
            Ok(_) => return,
            Err(IggyError::TransientNotAccepted) if Instant::now() < deadline => sleep(POLL).await,
            Err(error) => panic!("round {round} was not acknowledged: {error}"),
        }
    }
}

/// Every message of rounds 0 to `rounds - 1`, in order, from offset 0.
async fn expect_messages(cluster: &Cluster, rounds: u32) {
    let client = client(cluster).await;
    let stream = Identifier::named(STREAM).expect("stream");
    let topic = Identifier::named(TOPIC).expect("topic");
    let count = rounds * MESSAGES_PER_ROUND;
    let deadline = Instant::now() + BOOT_BUDGET;
    loop {
        let polled = client
            .poll_messages(
                &stream,
                &topic,
                PARTITION,
                &Consumer::default(),
                &PollingStrategy::offset(0),
                PollOptions {
                    count: count + 1,
                    ..PollOptions::default()
                },
            )
            .await;
        if let Ok(polled) = polled
            && polled.messages.len() >= usize::try_from(count).expect("count")
        {
            let payloads: Vec<String> = polled
                .messages
                .iter()
                .map(|message| String::from_utf8_lossy(&message.payload).into_owned())
                .collect();
            let expected: Vec<String> =
                (0..count).map(|index| format!("message-{index}")).collect();
            assert_eq!(payloads, expected);
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the cluster never served the {count} acknowledged messages"
        );
        sleep(POLL).await;
    }
}

/// An executable that reports `identity` as its build.
fn identity_script(directory: &Path, identity: &ReleaseIdentity) -> PathBuf {
    let reported = ReportedIdentity {
        format: 1,
        server: identity.key.server.to_string(),
        replica_wire_revision: identity.key.wire.0,
        protocol_minimum: identity.protocol.minimum,
        protocol_maximum: identity.protocol.maximum,
        storage_marker: identity.storage_marker.0.clone(),
        snapshot_min_readable: identity.snapshots.min_readable,
        snapshot_written: identity.snapshots.written,
        snapshot_activated: identity.snapshots.activated,
        snapshot_migration: identity.snapshots.migration,
        activation_level: identity.activation_level.0,
        client_table_magic: identity.client_table_magic.clone(),
        state_manifest_magic: identity.state_manifest_magic.clone(),
        exporter: identity.exporter,
        importer: identity.importer,
    };
    let line = serde_json::to_string(&reported).expect("identity");
    let path = directory.join("historical-server");
    fs::write(&path, format!("#!/bin/sh\nprintf '%s\\n' '{line}'\n")).expect("script");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).expect("permissions");
    path
}

/// The server the workspace built next to this test, as the integration harness finds it.
fn server_executable() -> PathBuf {
    if let Some(path) = env::var_os("CARGO_BIN_EXE_iggy-server") {
        return PathBuf::from(path);
    }
    let file_name = format!("iggy-server{}", env::consts::EXE_SUFFIX);
    let test_binary = env::current_exe().expect("test executable path");
    test_binary
        .ancestors()
        .map(|directory| directory.join(&file_name))
        .find(|candidate| candidate.is_file())
        .unwrap_or_else(|| {
            panic!(
                "no {file_name} next to {}, run cargo build --bin iggy-server first",
                test_binary.display()
            )
        })
}
