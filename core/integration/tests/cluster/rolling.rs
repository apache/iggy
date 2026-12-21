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
use iggy::prelude::{
    BatchProducer, Client, Consumer, Durability, Identifier, IdentityInfo, IggyError, IggyExpiry,
    IggyMessage, MessageClient, Partitioning, PollOptions, PollingStrategy, StreamClient,
    StreamCreateOptions, StreamDetails, TcpClient, TcpClientConfig, TopicClient,
    TopicCreateOptions, TopicDetails, UserClient,
};
use integration::harness::{ClusterPortReserver, IpAddrKind, TestServerConfig, cargo_bin_path};
use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair, date_time_ymd};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::net::SocketAddr;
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
    ClusterControl, ClusterEndpoint, ControlError, ControlFailure, Credentials, NodeHealth,
    SdkClusterControl,
};
use upgrade::deployment::TlsSettings;
use upgrade::ids::{DiskIncarnation, NodeSlot, PlanGeneration};
use upgrade::journal::ControlJournal;
use upgrade::matrix::{
    DeploymentProfile, MigrationStep, Qualification, RefusedRoute, RouteRefusal, StepMode,
    SupportMatrix,
};
use upgrade::release::{
    ActivationLevel, LinkVerdict, ReleaseIdentity, ReportedIdentity, WireRevision,
};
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
    let server = cargo_bin_path("iggy-server").expect("prebuilt server");
    let target = selected(&server);
    roll_every_order(&target, &target, &compiled_matrix().expect("catalog")).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the isolated build pair from scaling-compat.sh"]
async fn given_two_compatible_test_builds_when_rolling_every_order_should_preserve_each_ledger() {
    let build = |name: &str| {
        selected(Path::new(
            &std::env::var_os(name).expect("two-build fixture"),
        ))
    };
    let first = build("AUDIT_OLD_SERVER");
    let second = build("AUDIT_NEW_SERVER");
    assert_ne!(first.digest, second.digest);
    assert_ne!(first.identity.key, second.identity.key);
    assert_eq!(first.identity.link(&second.identity), LinkVerdict::Listed);
    assert_eq!(second.identity.link(&first.identity), LinkVerdict::Listed);
    let baseline = compiled_matrix().expect("catalog");
    let conditions = baseline
        .steps()
        .iter()
        .find(|step| step.mode == StepMode::Rolling)
        .expect("same-build rolling conditions")
        .conditions
        .clone();
    let step = |from: &SelectedExecutable, to: &SelectedExecutable| {
        MigrationStep{
        from:from.identity.key.clone(),
        to:to.identity.key.clone(),
        mode:StepMode::Rolling,
        conditions:conditions.clone(),
        qualification:Qualification::Qualified{evidence:vec!["cluster::rolling::given_two_compatible_test_builds_when_rolling_every_order_should_preserve_each_ledger".to_owned()]},
    }
    };
    let fixture = SupportMatrix::new(
        vec![step(&first, &second), step(&second, &first)],
        [first.identity.clone(), second.identity.clone()],
    )
    .expect("test-only release pair");
    roll_every_order(&first, &second, &fixture).await;
}

async fn ready_survey(cluster: &mut Cluster) -> Survey {
    let deadline = Instant::now() + BOOT_BUDGET;
    loop {
        let result = survey(&cluster.control, &mut cluster.executor).await;
        match result {
            Ok(observed)
                if observed.recovering.is_empty()
                    && observed
                        .members
                        .members
                        .iter()
                        .all(|member| member.health == NodeHealth::Ready)
                    && observed
                        .partitions
                        .iter()
                        .all(|part| part.eligible == part.voters) =>
            {
                return observed;
            }
            Ok(observed) if !observed.missing_evidence.is_empty() => {
                panic!("invalid survey: {:?}", observed.missing_evidence)
            }
            Ok(_)
            | Err(RollingError::Cluster(
                ControlError::RevisionChanged
                | ControlError::NoPrimary(
                    ControlFailure::NotPrimary(_) | ControlFailure::Unavailable(_),
                ),
            )) => {}
            Err(error) => panic!("survey failed: {error}"),
        }
        assert!(
            Instant::now() < deadline,
            "no stable survey before startup budget"
        );
        sleep(POLL).await;
    }
}

async fn roll_every_order(
    first: &SelectedExecutable,
    second: &SelectedExecutable,
    matrix: &SupportMatrix,
) {
    let mut cluster = Cluster::start(&first.path).await;
    let journal = cluster.root.path().join("journal");
    send_round(&cluster, 0).await;
    let initial = ready_survey(&mut cluster).await;
    assert_eq!(initial.partitions.len(), 1);
    let mut changed = first.clone();
    changed.digest = upgrade::ids::Digest::of(b"changed executable");
    assert!(matches!(
        initial.check_target(&changed),
        Err(upgrade::rolling::InvalidPlan::DifferentExecutable(_))
    ));
    let initial_disks = disks(&initial);
    let mut boots: BTreeMap<NodeSlot, _> = initial
        .processes
        .iter()
        .map(|(slot, process)| (*slot, process.boot))
        .collect();

    for (round, order) in (1..).zip(orders()) {
        let target = if round % 2 == 1 { second } else { first };
        let surveyed = ready_survey(&mut cluster).await;
        let assessment = assessment(&surveyed, target, matrix);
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

        let progress = if first.digest == second.digest {
            controller.drive(false).await
        } else {
            let (rolled, ()) = tokio::join!(
                controller.drive(false),
                send_during_roll(&cluster.clients, round)
            );
            rolled
        };

        let (_, control, executor) = controller.into_parts();
        cluster.control = control;
        cluster.executor = executor;
        assert_eq!(
            progress.expect("drive"),
            RollProgress::Completed,
            "order {order:?}"
        );
        let after = ready_survey(&mut cluster).await;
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
        if first.digest == second.digest {
            expect_messages(&cluster, round).await;
            send_round(&cluster, round).await;
        } else {
            expect_messages(&cluster, round + 1).await;
        }
    }
    expect_messages(&cluster, 7).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn given_an_incompatible_target_build_when_rolling_should_refuse_before_any_stop() {
    let server = cargo_bin_path("iggy-server").expect("prebuilt server");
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
    let assessment = assessment(&before, &target, &compiled_matrix().expect("catalog"));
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
        assessment.routes.feasible.is_empty(),
        "{}",
        assessment.explain()
    );
    assert_eq!(
        assessment.routes.refused,
        vec![RefusedRoute {
            steps: Vec::new(),
            reason: RouteRefusal::NoRoute,
        }],
        "no qualified alternative reaches {}",
        historical.key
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn given_private_tls_roots_when_surveying_should_verify_the_tcp_and_http_names() {
    let server = cargo_bin_path("iggy-server").expect("prebuilt server");
    let tls = TlsSettings {
        server_name: "localhost".to_owned(),
        ca_file: Some(certificate("iggy_ca_cert.pem")),
    };
    let mut cluster = Cluster::start_with_tls(&server, Some(&tls)).await;
    let observed = ready_survey(&mut cluster).await;
    assert!(observed.missing_evidence.is_empty());
    assert_eq!(observed.processes.len(), usize::from(VOTERS));
    let wrong = TlsSettings {
        server_name: "wrong.invalid".to_owned(),
        ..tls.clone()
    };
    let wrong_root = TlsSettings {
        ca_file: Some(certificate("iggy_cert.pem")),
        ..tls
    };
    for invalid in [wrong, wrong_root] {
        let mut endpoints = cluster.endpoints.clone();
        for endpoint in &mut endpoints {
            endpoint.tcp_tls = Some(invalid.clone());
            endpoint.http_tls = Some(invalid.clone());
        }
        let refused = SdkClusterControl::new(
            endpoints,
            Credentials::new(ROOT.to_owned(), ROOT.to_owned()),
            Duration::from_secs(3),
        )
        .expect("client");
        assert!(refused.members().await.is_err());
        assert!(refused.node_evidence(NodeSlot(0)).await.is_err());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn given_an_expired_server_certificate_when_surveying_should_refuse_tcp_and_https() {
    let server = cargo_bin_path("iggy-server").expect("prebuilt server");
    let directory = TempDir::new().expect("certificate directory");
    let mut authority = CertificateParams::default();
    authority.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    authority
        .distinguished_name
        .push(DnType::CommonName, "rolling test CA");
    let signing = KeyPair::generate().expect("signing key");
    let ca = authority.self_signed(&signing).expect("CA");
    let ca_path = directory.path().join("ca.pem");
    fs::write(&ca_path, ca.pem()).expect("write CA");
    let issuer = Issuer::new(authority, signing);
    let key = KeyPair::generate().expect("listener key");
    let key_path = directory.path().join("listener.key");
    fs::write(&key_path, key.serialize_pem()).expect("write listener key");
    let leaf_path = directory.path().join("listener.pem");
    let tls = TlsSettings {
        server_name: "localhost".to_owned(),
        ca_file: Some(ca_path.display().to_string()),
    };
    for expired in [false, true] {
        let mut params = CertificateParams::new(vec!["localhost".to_owned()]).expect("DNS name");
        params.not_before = date_time_ymd(2018, 1, 1);
        params.not_after = date_time_ymd(if expired { 2019 } else { 2099 }, 1, 1);
        let leaf = params
            .signed_by(&key, &issuer)
            .expect("listener certificate");
        fs::write(&leaf_path, leaf.pem()).expect("write listener certificate");
        let cluster = Cluster::launch_cluster(
            &server,
            Some(&tls),
            &leaf_path.display().to_string(),
            &key_path.display().to_string(),
        );
        if expired {
            for endpoint in &cluster.endpoints {
                let base = endpoint
                    .http
                    .as_ref()
                    .unwrap()
                    .strip_prefix("https://")
                    .unwrap();
                for address in [endpoint.tcp.as_str(), base] {
                    tokio::time::timeout(BOOT_BUDGET, async {
                        while tokio::net::TcpStream::connect(address).await.is_err() {
                            sleep(POLL).await;
                        }
                    })
                    .await
                    .expect("TLS listener bound");
                }
            }
            assert!(cluster.control.members().await.is_err());
            assert!(cluster.control.node_evidence(NodeSlot(0)).await.is_err());
        } else {
            cluster.await_ready().await;
            let evidence = cluster
                .control
                .node_evidence(NodeSlot(0))
                .await
                .expect("trusted HTTPS certificate");
            assert!(evidence.process_id > 0);
        }
    }
}

fn certificate(file: &str) -> String {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../certs")
        .join(file)
        .canonicalize()
        .expect("certificate")
        .display()
        .to_string()
}

/// Three supervised voters on their own disks.
struct Cluster {
    _reaper: Reaper,
    _ports: ClusterPortReserver,
    root: TempDir,
    clients: BTreeMap<NodeSlot, String>,
    endpoints: Vec<ClusterEndpoint>,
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
        Self::start_with_tls(server, None).await
    }

    async fn start_with_tls(server: &Path, tls: Option<&TlsSettings>) -> Self {
        let cluster = Self::launch_cluster(
            server,
            tls,
            &certificate("iggy_cert.pem"),
            &certificate("iggy_key.pem"),
        );
        cluster.await_ready().await;
        cluster
    }

    fn launch_cluster(
        server: &Path,
        tls: Option<&TlsSettings>,
        cert_path: &str,
        key_path: &str,
    ) -> Self {
        let root = TempDir::new().expect("cluster root");
        let config = TestServerConfig::builder()
            .quic_enabled(false)
            .websocket_enabled(false)
            .http_enabled(true)
            .build();
        let ports = ClusterPortReserver::reserve(usize::from(VOTERS), IpAddrKind::V4, &config)
            .expect("cluster ports");
        let addresses: Vec<_> = ports
            .all_addresses()
            .into_iter()
            .map(|node| NodeAddresses {
                tcp: node.tcp.expect("TCP"),
                replica: node.tcp_replica.expect("replica"),
                http: node.http.expect("HTTP"),
            })
            .collect();
        let mut launches: Vec<SlotLaunch> = (0..VOTERS)
            .map(|slot| launch(root.path(), &addresses, slot, server))
            .collect();
        let scheme = if tls.is_some() {
            for entry in &mut launches {
                for protocol in ["HTTP", "TCP"] {
                    for (field, value) in [
                        ("ENABLED", "true".to_owned()),
                        ("CERT_FILE", cert_path.to_owned()),
                        ("KEY_FILE", key_path.to_owned()),
                    ] {
                        let _old = entry
                            .environment
                            .insert(format!("IGGY_{protocol}_TLS_{field}"), value);
                    }
                }
            }
            "https"
        } else {
            "http"
        };
        let clients = (0..)
            .zip(&addresses)
            .map(|(slot, node)| (NodeSlot(slot), node.tcp.to_string()))
            .collect();
        let endpoints: Vec<_> = addresses
            .iter()
            .zip(0..)
            .map(|(node, slot)| ClusterEndpoint {
                tcp_tls: tls.cloned(),
                http_tls: tls.cloned(),
                slot: NodeSlot(slot),
                tcp: node.tcp.to_string(),
                http: Some(format!("{scheme}://{}", node.http)),
                metrics_path: "/rolling-metrics".to_owned(),
            })
            .collect();
        let control = SdkClusterControl::new(
            endpoints.clone(),
            Credentials::new(ROOT.to_owned(), ROOT.to_owned()),
            Duration::from_secs(10),
        )
        .expect("control");
        let supervisor = Supervisor::new(launches.clone()).expect("supervisor");
        let mut cluster = Self {
            _reaper: Reaper { launches },
            _ports: ports,
            root,
            clients,
            endpoints,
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

fn assessment(survey: &Survey, target: &SelectedExecutable, matrix: &SupportMatrix) -> Assessment {
    assess(
        matrix,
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
            replication_factor: Some(u32::from(VOTERS)),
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

async fn send_during_roll(clients: &BTreeMap<NodeSlot, String>, round: u32) {
    let stream = Identifier::named(STREAM).expect("stream");
    let topic = Identifier::named(TOPIC).expect("topic");
    let deadline = Instant::now() + BOOT_BUDGET;
    for sequence in 0..MESSAGES_PER_ROUND {
        let index = round * MESSAGES_PER_ROUND + sequence;
        let producer = BatchProducer::new(u64::from(round), 0, sequence).expect("test producer");
        'retry: loop {
            assert!(Instant::now() < deadline, "no confirmation for {index}");
            for address in clients.values() {
                let write = async {
                    let client = TcpClient::create(Arc::new(TcpClientConfig {
                        server_address: address.clone(),
                        ..TcpClientConfig::default()
                    }))?;
                    client.connect().await?;
                    let _login = client.login_user(ROOT, ROOT).await?;
                    let mut batch =
                        vec![IggyMessage::from_str(&format!("message-{index}")).expect("message")];
                    client
                        .send_producer_messages(&stream, &topic, PARTITION, producer, &mut batch)
                        .await
                };
                if let Ok(Ok(reply)) = tokio::time::timeout(Duration::from_secs(3), write).await {
                    assert_eq!(reply.confirmations.len(), 1);
                    assert_eq!(reply.confirmations[0].base_offset, u64::from(index));
                    break 'retry;
                }
            }
            sleep(POLL).await;
        }
        sleep(POLL).await;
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
        format: 3,
        server: identity.key.server.to_string(),
        replica_wire_revision: identity.key.wire.0,
        protocol_minimum: identity.protocol.minimum,
        protocol_maximum: identity.protocol.maximum,
        storage_marker: identity.storage_marker.0.clone(),
        snapshot_min_readable: identity.snapshots.min_readable,
        snapshot_written: identity.snapshots.written,
        snapshot_activated: identity.snapshots.activated,
        snapshot_migration: identity.snapshots.migration,
        checkpoint_min_readable: identity.checkpoints.min_readable,
        checkpoint_written: identity.checkpoints.written,
        checkpoint_activated: identity.checkpoints.activated,
        checkpoint_linked: identity.checkpoints.linked,
        compatible_releases: identity.compatible_releases.clone(),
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
