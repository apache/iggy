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

//! Coordinated restarts, restores and staged copies of three real voters.

#![cfg(target_os = "linux")]
#![expect(
    clippy::expect_used,
    clippy::panic,
    reason = "a test fails loudly on a missing binary or a broken assumption"
)]

use iggy::binary::BinaryTransport;
use iggy::prelude::{
    ActivateRelease, BatchProducer, Client, ClusterClient, ClusterOperationSelector,
    ClusterOperationState, ClusterRequestId, Identifier, IdentityInfo, IggyError, IggyExpiry,
    IggyMessage, MessageClient, PageQuery, Partitioning, StreamClient, StreamCreateOptions,
    StreamDetails, TcpClient, TcpClientConfig, TopicClient, TopicCreateOptions, TopicDetails,
    UserClient,
};
use iggy::prelude::{
    AdmitClusterNode, ClusterCommittedRole, ClusterNodeEndpoint, ClusterNodeId, IggyTimestamp,
    JoinGrantSecret, PromoteMetadataVoters, RemoveMetadataVoter, ReplaceClusterNode,
};
use iggy_binary_protocol::codes::GET_PARTITION_EPOCH_ROUTE_CODE;
use iggy_binary_protocol::requests::messages::GetPartitionRouteRequest;
use iggy_binary_protocol::responses::messages::PartitionEpochRouteResponse;
use iggy_binary_protocol::{WireDecode, WireEncode};
use iggy_common::wire_conversions::identifier_to_wire;
use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::fs;
use std::net::{SocketAddr, TcpListener};
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tokio::time::{Instant, sleep};
use upgrade::assessment::{
    Assessment, AssessmentRequest, BlockerKind, ControlProof, SlotHealth, Supervision, assess,
};
use upgrade::catalog::{compiled_matrix, historical_identities};
use upgrade::cluster_control::{
    ClusterControl, ClusterEndpoint, Credentials, ReleaseState, SdkClusterControl,
};
use upgrade::deployment::TlsSettings;
use upgrade::ids::{ClusterLifetime, NodeSlot, PlanGeneration};
use upgrade::journal::{ControlJournal, RecoveryCause, StepOutcome};
use upgrade::matrix::{DeploymentProfile, StepMode, SupportMatrix};
use upgrade::release::{ActivationLevel, ReleaseIdentity, WireRevision};
use upgrade::restart::{
    AssessmentInputs, BackupSettings, Canary, CoordinatedKind, CoordinatedOutcome, CoordinatedPlan,
    CoordinatedRestart, IdentityProof, Ledger, LocalRestartExecutor, PinnedBuild, PlannedSlot,
    RecoveryRecord, RestartExecutor, RestartReport, RestartSettings, RunOutcome,
    recovery_record_path,
};
use upgrade::rolling::{deployment_observation, survey};
use upgrade::selection::{self, FileSelectors};
use upgrade::staging::{self, StagingRequest};
use upgrade::supervisor::LocalExecutor;
use upgrade::supervisor::{ProcessIdentity, SlotLaunch, StopReport, Supervisor, digest_file};

const VOTERS: u8 = 3;
const ROOT: &str = "iggy";
const STREAM: &str = "restart-stream";
const TOPIC: &str = "restart-topic";
const MESSAGES_PER_ROUND: u32 = 20;
const POLL: Duration = Duration::from_millis(200);
const BOOT_BUDGET: Duration = Duration::from_secs(120);
const STOP_GRACE: Duration = Duration::from_secs(30);
const GROWTH_ALLOWANCE: u64 = 512 * 1024 * 1024;
const CONFIG_PATH_VARIABLE: &str = "IGGY_CONFIG_PATH";
const COVERAGE_PROFILE_VARIABLE: &str = "LLVM_PROFILE_FILE";
const SOURCE_15_SERVER: &str = "AUDIT_CHAIN_15_SERVER";
const SOURCE_15_CONFIG: &str = "AUDIT_CHAIN_15_CONFIG";
const TARGET_16_SERVER: &str = "AUDIT_CHAIN_16_SERVER";
const TARGET_16_CONFIG: &str = "AUDIT_CHAIN_16_CONFIG";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn given_an_expiring_canary_when_planning_should_refuse_before_a_stop() {
    let build = reported(&server_executable());
    let cluster = Cluster::start(&build, None);
    write_round(&cluster, 0, "before").await;
    let client = TcpClient::create(Arc::new(TcpClientConfig {
        server_address: cluster.endpoints[0].tcp.clone(),
        ..TcpClientConfig::default()
    }))
    .expect("client");
    client.connect().await.expect("connect");
    let _identity = client.login_user(ROOT, ROOT).await.expect("login");
    let expiring = Canary {
        topic: "expiring".to_owned(),
        ..canary()
    };
    let stream = Identifier::named(STREAM).expect("stream");
    let options = TopicCreateOptions {
        partitions_count: Some(1),
        message_expiry: Some(IggyExpiry::ExpireDuration(Duration::from_secs(60).into())),
        ..TopicCreateOptions::default()
    };
    let _created = client
        .create_topic(&stream, &expiring.topic, &options)
        .await
        .expect("topic");
    let mut controller = cluster.controller(compiled_matrix().expect("matrix"));
    let executor = controller.executor_mut();
    executor
        .validate_canaries(&[canary()])
        .await
        .expect("permanent canary");
    let refused = executor
        .validate_canaries(&[expiring])
        .await
        .expect_err("expiring topic");
    assert!(refused.to_string().contains("never expire"), "{refused}");
    assert!(
        executor
            .planned_slots(&build, &build)
            .expect("slots")
            .values()
            .all(|slot| slot.process.is_some())
    );
    assert!(controller.journal().state().open_plan().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn given_three_voters_of_one_build_when_restarting_together_should_back_up_rehearse_select_and_verify()
 {
    for level in [ActivationLevel(1), ActivationLevel(2)] {
        restart_same_build(level).await;
    }
}

async fn restart_same_build(level: ActivationLevel) {
    let server = server_executable();
    let build = reported(&server);
    let cluster = Cluster::start_with_auth(&build, None, level == ActivationLevel(2));
    write_round_with_lost_reply(&cluster, 0, "before").await;
    let mut controller = cluster.controller(compiled_matrix().expect("matrix"));
    assert_eq!(
        cluster.ledger(&mut controller).await,
        expected(&[(0, "before")])
    );

    if level == ActivationLevel(2) {
        cluster.activate().await;
    }
    let (generation, report) = cluster.restart(&mut controller, &build, &build).await;
    assert_eq!(recorded_levels(&controller), [Some(level); 3]);

    assert_eq!(report.kind, CoordinatedKind::Restart);
    assert_eq!(report.verified.ledger, expected(&[(0, "before")]));
    assert_eq!(report.verified.wire, build.identity.key.wire.0);
    let backup = cluster.root.path().join("backup");
    let record =
        RecoveryRecord::load(&recovery_record_path(&backup, generation)).expect("recovery record");
    assert_eq!(record.cutoff, report.verified.ledger);
    assert_eq!(record.backup.recovery_point, report.recovery_point);
    let selection = controller
        .journal()
        .state()
        .selection
        .clone()
        .expect("a selection");
    for slot in (0..VOTERS).map(NodeSlot) {
        selection::check(Some(&selection), slot, build.digest, &mut FileSelectors)
            .expect("the selected build may start");
        assert!(
            selection::check(
                Some(&selection),
                slot,
                upgrade::ids::Digest::of(b"another build"),
                &mut FileSelectors,
            )
            .is_err()
        );
        let (manifest, _) =
            staging::verify_generation(&record.backup.slots[&slot].generation).expect("backup");
        assert_ne!(manifest.entries, Vec::new());
    }
    verify_adoption(&cluster, &build, &selection, &report).await;
    let rehearsal = cluster.root.path().join("rehearsal");
    assert!(
        fs::read_dir(rehearsal.join(format!("g{}", generation.0)))
            .ok()
            .and_then(|mut entries| entries.next())
            .is_none(),
        "the rehearsal clones were removed"
    );
    write_round_with_lost_reply(&cluster, 1, "after").await;
    assert_eq!(
        cluster.ledger(&mut controller).await,
        expected(&[(0, "before"), (1, "after")])
    );
    let mut plan = controller
        .journal()
        .state()
        .latest_plan()
        .expect("plan")
        .plan
        .clone();
    let verified = controller
        .executor_mut()
        .verify(&plan, &build, &report.verified.processes, &record.cutoff)
        .await
        .expect("verify with later traffic");
    assert_eq!(verified.ledger, record.cutoff);
    assert_eq!(verified.additional_messages, MESSAGES_PER_ROUND as usize);

    let untouched = NodeSlot(0);
    plan.slots
        .get_mut(&untouched)
        .expect("planned slot")
        .process = Some(report.verified.processes[&untouched]);
    fs::remove_file(&cluster.launches[0].log_file).expect("service unit logs elsewhere");
    let _source = controller
        .executor_mut()
        .verify(&plan, &build, &report.verified.processes, &record.cutoff)
        .await
        .expect("the untouched process needs no supervisor boot log");

    verify_restore_guards(&cluster, &mut controller, &backup, record);
}

/// The activation level of the assessment, the source rehearsal and the
/// verified set of the latest plan.
fn recorded_levels(
    controller: &CoordinatedRestart<LocalRestartExecutor>,
) -> [Option<ActivationLevel>; 3] {
    let plan = controller.journal().state().latest_plan().expect("plan");
    let reported = |pick: fn(&CoordinatedOutcome) -> Option<ReleaseState>| {
        plan.steps
            .iter()
            .find_map(|step| match &step.outcome {
                Some(StepOutcome::Coordinated(outcome)) => pick(outcome),
                _ => None,
            })
            .map(|state| state.activation_level)
    };
    [
        plan.plan
            .assessment
            .as_ref()
            .map(|inputs| inputs.observation.activation_level),
        reported(|outcome| {
            let CoordinatedOutcome::Rehearsed(rehearsal) = outcome else {
                return None;
            };
            rehearsal.release
        }),
        reported(|outcome| {
            let CoordinatedOutcome::Verified(verified) = outcome else {
                return None;
            };
            verified.release
        }),
    ]
}

fn verify_restore_guards(
    cluster: &Cluster,
    controller: &mut CoordinatedRestart<LocalRestartExecutor>,
    backup: &Path,
    record: RecoveryRecord,
) {
    let file = cluster.root.path().join(".env");
    fs::write(&file, "IGGY_TIERED_STORAGE_PATH=/other").expect("change store path");
    let drifted = controller.restore_plan(backup, record.clone(), 0);
    assert!(
        matches!(
            drifted,
            Err(upgrade::restart::RestartError::Slot {
                reason: "the original launch configuration changed",
                ..
            })
        ),
        "{drifted:?}"
    );
    fs::remove_file(file).expect("restore environment");
    let mut settings = cluster.settings();
    settings.restart_policies_disabled = false;
    let refused = LocalRestartExecutor::new(settings)
        .expect("executor")
        .restore_plan(backup, record, 0);
    assert!(
        matches!(refused, Err(upgrade::restart::RestartError::InvalidPlan(_))),
        "{refused:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn given_private_tls_listeners_when_restarting_together_should_sample_rehearse_and_verify_over_tls()
 {
    let build = reported(&server_executable());
    let tls = TlsSettings {
        server_name: "localhost".to_owned(),
        ca_file: Some(certificate("iggy_ca_cert.pem")),
    };
    let cluster = Cluster::start_with_tls(&build, &tls);
    write_round_with_lost_reply(&cluster, 0, "before").await;
    let mut controller = cluster.controller(compiled_matrix().expect("matrix"));
    assert_eq!(
        cluster.ledger(&mut controller).await,
        expected(&[(0, "before")])
    );

    let (generation, report) = cluster.restart(&mut controller, &build, &build).await;

    assert_eq!(report.kind, CoordinatedKind::Restart);
    assert_eq!(report.verified.ledger, expected(&[(0, "before")]));
    assert_eq!(report.verified.processes.len(), usize::from(VOTERS));
    let record = RecoveryRecord::load(&recovery_record_path(&cluster.backup().root, generation))
        .expect("recovery record");
    assert_eq!(record.cutoff, report.verified.ledger);
    assert!(
        fs::read_dir(
            cluster
                .root
                .path()
                .join("rehearsal")
                .join(format!("g{}", generation.0))
        )
        .ok()
        .and_then(|mut entries| entries.next())
        .is_none(),
        "the rehearsal clones were removed"
    );
    write_round(&cluster, 1, "after").await;
    assert_eq!(
        cluster.ledger(&mut controller).await,
        expected(&[(0, "before"), (1, "after")])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn given_wrong_tls_trust_when_restarting_together_should_refuse_before_any_stop() {
    let build = reported(&server_executable());
    let tls = TlsSettings {
        server_name: "localhost".to_owned(),
        ca_file: Some(certificate("iggy_ca_cert.pem")),
    };
    let cluster = Cluster::start_with_tls(&build, &tls);
    write_round(&cluster, 0, "before").await;
    let mut controller = cluster.controller(compiled_matrix().expect("matrix"));
    let (slots, inputs) = cluster
        .inputs(
            &mut controller,
            &build,
            &build,
            StepMode::CoordinatedRestart,
        )
        .await;
    drop(controller);
    let assessment = assess(
        &compiled_matrix().expect("matrix"),
        &inputs.request,
        &inputs.observation,
        &inputs.control,
    )
    .expect("assessment");
    let inputs = Arc::new(inputs);
    let lifetime = cluster.lifetime().await;
    let wrong_name = TlsSettings {
        server_name: "wrong.invalid".to_owned(),
        ..tls.clone()
    };
    let wrong_root = TlsSettings {
        ca_file: Some(certificate("iggy_cert.pem")),
        ..tls
    };
    for case in [("wrong-name", &wrong_name), ("wrong-root", &wrong_root)] {
        assert_wrong_tls_refused(
            &cluster,
            case,
            lifetime,
            &slots,
            &build,
            &assessment,
            &inputs,
        )
        .await;
    }
    let mut plaintext = cluster.settings();
    for endpoint in &mut plaintext.endpoints {
        endpoint.tcp_tls = None;
        endpoint.http_tls = None;
        endpoint.http = endpoint
            .http
            .as_ref()
            .map(|base| base.replacen("https://", "http://", 1));
    }
    let downgraded = LocalRestartExecutor::new(plaintext)
        .expect("executor")
        .planned_slots(&build, &build)
        .expect_err("plaintext endpoints of TLS listeners");
    assert!(
        downgraded
            .to_string()
            .contains("over HTTPS during rehearsal"),
        "{downgraded}"
    );

    let mut current = LocalRestartExecutor::new(cluster.settings()).expect("executor");
    let running: BTreeMap<_, _> = current
        .planned_slots(&build, &build)
        .expect("slots")
        .into_iter()
        .map(|(slot, planned)| (slot, planned.process))
        .collect();
    let before: BTreeMap<_, _> = slots
        .into_iter()
        .map(|(slot, planned)| (slot, planned.process))
        .collect();
    assert_eq!(running, before, "a refused plan stopped a voter");
    assert_eq!(
        current.sample(&[canary()]).await.expect("ledger"),
        expected(&[(0, "before")])
    );
}

async fn assert_wrong_tls_refused(
    cluster: &Cluster,
    (name, invalid): (&str, &TlsSettings),
    lifetime: ClusterLifetime,
    slots: &BTreeMap<NodeSlot, PlannedSlot>,
    build: &PinnedBuild,
    assessment: &Assessment,
    inputs: &Arc<AssessmentInputs>,
) {
    let mut settings = cluster.settings();
    for endpoint in &mut settings.endpoints {
        endpoint.tcp_tls = Some(invalid.clone());
        endpoint.http_tls = Some(invalid.clone());
    }
    let (journal, _) =
        ControlJournal::open(&cluster.root.path().join("journal").join(name)).expect("journal");
    let mut refused = CoordinatedRestart::new(
        journal,
        LocalRestartExecutor::new(settings).expect("executor"),
        compiled_matrix().expect("matrix"),
    );
    assert!(
        refused
            .executor_mut()
            .observe(lifetime, slots, build, build, &cluster.backup())
            .await
            .is_err(),
        "{name} observed the voters"
    );
    let _generation = refused
        .accept(
            assessment.digest,
            CoordinatedPlan {
                kind: CoordinatedKind::Restart,
                source: build.clone(),
                target: build.clone(),
                slots: slots.clone(),
                backup: cluster.backup(),
                canaries: vec![canary()],
                assessment: Some(Arc::clone(inputs)),
                recovery: None,
            },
        )
        .expect("accept");
    let RunOutcome::Halted(halt) = refused.run().await.expect("run") else {
        panic!("{name} ran past the canary sample")
    };
    assert_eq!(halt.cause, RecoveryCause::VerificationFailed, "{name}");
    assert!(
        halt.detail.contains("before the stop"),
        "{name}: {}",
        halt.detail
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires revision 15 and 16 server builds"]
async fn given_revision_15_voters_when_moving_to_16_should_refuse_rolling_restart_together_and_restore_the_backup()
 {
    let source = declared(SOURCE_15_SERVER, None, 15);
    let target = declared(TARGET_16_SERVER, Some(TARGET_16_CONFIG), 16);
    let source_config = PathBuf::from(env::var(SOURCE_15_CONFIG).expect(SOURCE_15_CONFIG));
    let cluster = Cluster::start(&source, Some(&source_config));
    write_round(&cluster, 0, "before").await;
    let mut controller = cluster.controller(compiled_matrix().expect("matrix"));

    let rolling = cluster
        .assessment(&mut controller, &source, &target, StepMode::Rolling)
        .await;
    let (generation, restarted) = cluster.restart(&mut controller, &source, &target).await;
    write_round(&cluster, 1, "discarded").await;
    let later = cluster.ledger(&mut controller).await;
    drop(controller);
    let mut reopened = cluster.controller(compiled_matrix().expect("matrix"));
    let restored = cluster.restore(&mut reopened, generation).await;
    write_round(&cluster, 1, "rewritten").await;
    let rewritten = cluster.ledger(&mut reopened).await;

    assert!(
        rolling.selected.is_none(),
        "no rolling step leads from 15 to 16: {}",
        rolling.explain()
    );
    assert_eq!(restarted.verified.wire, 16);
    assert_eq!(restarted.verified.ledger, expected(&[(0, "before")]));
    assert_eq!(later, expected(&[(0, "before"), (1, "discarded")]));
    assert_eq!(restored.kind, CoordinatedKind::Restore);
    assert_eq!(restored.verified.wire, 15);
    assert_eq!(restored.verified.ledger, restarted.verified.ledger);
    assert_eq!(restored.recovery_point, restarted.recovery_point);
    let discarded: Vec<u64> = restored
        .discarded
        .iter()
        .map(|write| write.entry.offset)
        .collect();
    let expected_offsets: Vec<u64> =
        (u64::from(MESSAGES_PER_ROUND)..u64::from(2 * MESSAGES_PER_ROUND)).collect();
    assert_eq!(discarded, expected_offsets);
    assert_eq!(rewritten, expected(&[(0, "before"), (1, "rewritten")]));
    let reused =
        &rewritten.partitions[0].entries[usize::try_from(MESSAGES_PER_ROUND).expect("count")..];
    for (write, entry) in restored.discarded.iter().zip(reused) {
        assert_eq!(write.entry.offset, entry.offset);
        assert_ne!(
            write.entry.digest, entry.digest,
            "offset {} holds a new payload",
            entry.offset
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn given_a_stopped_set_when_staging_every_disk_should_read_back_the_same_ledger_from_isolated_copies()
 {
    let server = server_executable();
    let build = reported(&server);
    let cluster = Cluster::start(&build, None);
    write_round(&cluster, 0, "before").await;
    let mut controller = cluster.controller(compiled_matrix().expect("matrix"));
    let before = cluster.ledger(&mut controller).await;
    cluster.stop_all();
    let sample = tokio::time::timeout(
        Duration::from_secs(35),
        controller.executor_mut().sample(&[canary()]),
    )
    .await
    .expect("stopped nodes must not reconnect indefinitely");
    assert!(sample.is_err(), "{sample:?}");
    let copies = cluster.root.path().join("copies");
    fs::create_dir_all(&copies).expect("copies");
    let mut copy_launches = Vec::new();
    let mut manifests = BTreeMap::new();
    for launch in &cluster.launches {
        let generation = copies.join(format!("node-{}", launch.slot.0));
        let staged = staging::stage(
            &StagingRequest {
                source: launch.data_directory.clone(),
                generation: generation.clone(),
                reserve: 0,
                quota: None,
            },
            |_| ControlFlow::Continue(()),
        )
        .expect("stage");
        assert_ne!(staged.manifest.entries, Vec::new());
        let _: Option<staging::Manifest> = manifests.insert(launch.slot, staged.manifest);
        let mut copy = launch.clone();
        let _: Option<String> = copy
            .environment
            .insert("IGGY_PATH".to_owned(), generation.display().to_string());
        copy.data_directory.clone_from(&generation);
        copy.working_directory = generation;
        copy.log_file = copies.join(format!("node-{}.log", launch.slot.0));
        copy_launches.push(copy);
    }

    let mut isolated = Supervisor::new(copy_launches.clone()).expect("supervisor");
    for launch in &copy_launches {
        let _: ProcessIdentity = isolated
            .start(launch.slot, &build.executable, build.digest)
            .expect("start a copy");
    }
    let read_back = cluster.await_ledger(&mut controller, &before).await;
    for launch in &copy_launches {
        for occupant in isolated.occupants(launch.slot).expect("occupants") {
            let _: StopReport = isolated.stop(&occupant, STOP_GRACE).expect("stop a copy");
        }
    }

    assert_eq!(read_back, before);
    for launch in &cluster.launches {
        staging::verify_tree(&launch.data_directory, &manifests[&launch.slot])
            .expect("the original disk is untouched");
    }
}

/// Three voters on their own disks under one root, with the cluster access of a deployment.
struct Cluster {
    _reaper: Reaper,
    root: TempDir,
    launches: Vec<SlotLaunch>,
    endpoints: Vec<ClusterEndpoint>,
}

/// Kills every process whose working directory lies below the root when
/// dropped, rehearsal clones included. Declared before the root so it runs first.
struct Reaper {
    root: PathBuf,
}

struct NodeAddresses {
    tcp: SocketAddr,
    replica: SocketAddr,
    http: SocketAddr,
}

impl Cluster {
    fn start(build: &PinnedBuild, configuration: Option<&Path>) -> Self {
        Self::start_with_auth(build, configuration, false)
    }

    fn start_with_auth(
        build: &PinnedBuild,
        configuration: Option<&Path>,
        authenticated: bool,
    ) -> Self {
        Self::start_with(build, configuration, authenticated, None)
    }

    fn start_with_tls(build: &PinnedBuild, tls: &TlsSettings) -> Self {
        Self::start_with(build, None, false, Some(tls))
    }

    fn start_with(
        build: &PinnedBuild,
        configuration: Option<&Path>,
        authenticated: bool,
        tls: Option<&TlsSettings>,
    ) -> Self {
        let root = TempDir::new().expect("cluster root");
        let addresses = reserve_addresses();
        let mut launches: Vec<SlotLaunch> = (0..VOTERS)
            .map(|slot| launch(root.path(), &addresses, slot, build, configuration))
            .collect();
        if tls.is_some() {
            for launch in &mut launches {
                for protocol in ["HTTP", "TCP"] {
                    launch.environment.extend([
                        (format!("IGGY_{protocol}_TLS_ENABLED"), "true".to_owned()),
                        (
                            format!("IGGY_{protocol}_TLS_CERT_FILE"),
                            certificate("iggy_cert.pem"),
                        ),
                        (
                            format!("IGGY_{protocol}_TLS_KEY_FILE"),
                            certificate("iggy_key.pem"),
                        ),
                    ]);
                }
            }
        }
        let scheme = if tls.is_some() { "https" } else { "http" };
        if authenticated {
            for launch in &mut launches {
                launch.environment.extend([
                    ("IGGY_CLUSTER_AUTH_ENABLED".to_owned(), "true".to_owned()),
                    (
                        "IGGY_CLUSTER_AUTH_SHARED_SECRET".to_owned(),
                        "restart-test-secret-0123456789abcdef".to_owned(),
                    ),
                ]);
            }
        }
        if configuration.is_none() {
            install_file_roster(root.path(), &addresses, &mut launches);
        }
        let endpoints = addresses
            .iter()
            .zip(0..)
            .map(|(node, slot)| ClusterEndpoint {
                tcp_tls: tls.cloned(),
                http_tls: tls.cloned(),
                slot: NodeSlot(slot),
                tcp: node.tcp.to_string(),
                http: Some(format!("{scheme}://{}", node.http)),
                metrics_path: "/metrics".to_owned(),
            })
            .collect();
        let mut supervisor = Supervisor::new(launches.clone()).expect("supervisor");
        for slot in (0..VOTERS).map(NodeSlot) {
            let _: ProcessIdentity = supervisor
                .start(slot, &build.executable, build.digest)
                .expect("start a voter");
        }
        Self {
            _reaper: Reaper {
                root: root.path().to_path_buf(),
            },
            root,
            launches,
            endpoints,
        }
    }

    fn settings(&self) -> RestartSettings {
        RestartSettings {
            launches: self.launches.clone(),
            endpoints: self.endpoints.clone(),
            credentials: Credentials::new(ROOT.to_owned(), ROOT.to_owned()),
            grace: STOP_GRACE,
            call_timeout: Duration::from_secs(10),
            restart_policies_disabled: true,
            poll_interval: POLL,
            boot_budget: BOOT_BUDGET,
        }
    }

    fn controller(&self, matrix: SupportMatrix) -> CoordinatedRestart<LocalRestartExecutor> {
        let (journal, _) =
            ControlJournal::open(&self.root.path().join("journal/coordinated")).expect("journal");
        let executor = LocalRestartExecutor::new(self.settings()).expect("executor");
        CoordinatedRestart::new(journal, executor, matrix)
    }

    fn backup(&self) -> BackupSettings {
        BackupSettings {
            root: self.root.path().join("backup"),
            rehearsal: self.root.path().join("rehearsal"),
            object_stores: Vec::new(),
            reserve: 0,
            growth_allowance: GROWTH_ALLOWANCE,
        }
    }

    async fn activate(&self) {
        let control = SdkClusterControl::new(
            self.endpoints.clone(),
            Credentials::new(ROOT.to_owned(), ROOT.to_owned()),
            Duration::from_secs(10),
        )
        .expect("cluster control");
        let deadline = Instant::now() + BOOT_BUDGET;
        let members = loop {
            let members = control.members().await.expect("read members");
            if members.members.iter().all(|member| member.disk.0 != 0) {
                break members;
            }
            assert!(Instant::now() < deadline, "voters did not bind their disks");
            sleep(POLL).await;
        };
        let client = TcpClient::create(Arc::new(TcpClientConfig {
            server_address: self.endpoints[usize::from(members.observer.0)].tcp.clone(),
            ..TcpClientConfig::default()
        }))
        .expect("primary client");
        client.connect().await.expect("connect");
        let _identity = client.login_user(ROOT, ROOT).await.expect("login");
        let receipt = client
            .activate_release(&ActivateRelease {
                request_id: ClusterRequestId::generate().expect("activation id"),
                expected_revision: members.revision.0,
                source_level: 1,
                target_level: 2,
            })
            .await
            .expect("start release activation");
        loop {
            let operation = client
                .get_cluster_operation(
                    ClusterOperationSelector::Operation(receipt.operation_id),
                    &PageQuery::default(),
                )
                .await
                .expect("read release activation");
            if operation.state == ClusterOperationState::Completed {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "activation stalled: {operation:?}"
            );
            sleep(POLL).await;
        }
    }

    async fn lifetime(&self) -> ClusterLifetime {
        let control = SdkClusterControl::new(
            self.endpoints.clone(),
            Credentials::new(ROOT.to_owned(), ROOT.to_owned()),
            Duration::from_secs(10),
        )
        .expect("control");
        let deadline = Instant::now() + BOOT_BUDGET;
        loop {
            match control.lifetime().await {
                Ok(lifetime) => return lifetime,
                Err(error) => assert!(Instant::now() < deadline, "no cluster identity: {error}"),
            }
            sleep(POLL).await;
        }
    }

    async fn assessment(
        &self,
        controller: &mut CoordinatedRestart<LocalRestartExecutor>,
        source: &PinnedBuild,
        target: &PinnedBuild,
        mode: StepMode,
    ) -> Assessment {
        let (_, inputs) = self.inputs(controller, source, target, mode).await;
        assess(
            &compiled_matrix().expect("matrix"),
            &inputs.request,
            &inputs.observation,
            &inputs.control,
        )
        .expect("assessment")
    }

    async fn inputs(
        &self,
        controller: &mut CoordinatedRestart<LocalRestartExecutor>,
        source: &PinnedBuild,
        target: &PinnedBuild,
        mode: StepMode,
    ) -> (BTreeMap<NodeSlot, PlannedSlot>, AssessmentInputs) {
        let slots = controller
            .executor_mut()
            .planned_slots(source, target)
            .expect("slots");
        let lifetime = self.lifetime().await;
        let deadline = Instant::now() + BOOT_BUDGET;
        let observation = loop {
            let result = controller
                .executor_mut()
                .observe(lifetime, &slots, source, target, &self.backup())
                .await;
            if let Ok(ready) = result.as_ref()
                && ready
                    .slots
                    .iter()
                    .all(|slot| slot.health == SlotHealth::Ready)
                && ready
                    .groups
                    .iter()
                    .all(|group| group.voters == group.eligible)
            {
                break result.expect("checked observation");
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for settled evidence: {result:?}"
            );
            sleep(POLL).await;
        };
        assert!(
            observation.committed_groups.len() > 1,
            "the running cluster has a partition"
        );
        let mut omitted = slots.clone();
        let _dropped = omitted.pop_first();
        assert!(
            controller
                .executor_mut()
                .observe(lifetime, &omitted, source, target, &self.backup())
                .await
                .is_err(),
            "an omitted voter must not disappear from the assessment"
        );
        let mut wrong_disk = slots.clone();
        wrong_disk
            .values_mut()
            .next()
            .expect("assigned disk")
            .root
            .disk
            .0 ^= 1;
        assert!(
            controller
                .executor_mut()
                .observe(lifetime, &wrong_disk, source, target, &self.backup())
                .await
                .is_err()
        );
        assert!(
            controller
                .executor_mut()
                .observe(
                    ClusterLifetime(lifetime.0 ^ 1),
                    &slots,
                    source,
                    target,
                    &self.backup()
                )
                .await
                .is_err()
        );
        let inputs = AssessmentInputs {
            request: AssessmentRequest {
                target: target.identity.key.clone(),
                profile: DeploymentProfile {
                    replica_auth: observation.replica_auth,
                    activation_level: observation.activation_level,
                    installed_client_protocols: BTreeSet::new(),
                    accepted_modes: BTreeSet::from([mode]),
                },
            },
            observation,
            control: ControlProof {
                supervision: Supervision::ExclusiveLocal,
                restart_policies_disabled: true,
            },
        };
        (slots, inputs)
    }

    async fn restart(
        &self,
        controller: &mut CoordinatedRestart<LocalRestartExecutor>,
        source: &PinnedBuild,
        target: &PinnedBuild,
    ) -> (PlanGeneration, RestartReport) {
        let (slots, inputs) = self
            .inputs(controller, source, target, StepMode::CoordinatedRestart)
            .await;
        let matrix = compiled_matrix().expect("matrix");
        let assessment = assess(
            &matrix,
            &inputs.request,
            &inputs.observation,
            &inputs.control,
        )
        .expect("assessment");
        let blockers: Vec<BlockerKind> = assessment
            .blockers
            .iter()
            .map(|blocker| blocker.kind)
            .collect();
        assert!(assessment.selected.is_some(), "{}", assessment.explain());
        assert_eq!(blockers, vec![BlockerKind::NoRecoveryPoint]);
        assert!(CoordinatedPlan::can_start(&assessment));
        let mut blocked = assessment.clone();
        blocked.blockers[0].kind = BlockerKind::MixedSource;
        assert!(!CoordinatedPlan::can_start(&blocked));
        blocked.selected = None;
        blocked.blockers.clear();
        assert!(!CoordinatedPlan::can_start(&blocked));
        let generation = controller
            .accept(
                assessment.digest,
                CoordinatedPlan {
                    kind: CoordinatedKind::Restart,
                    source: source.clone(),
                    target: target.clone(),
                    slots,
                    backup: self.backup(),
                    canaries: vec![canary()],
                    assessment: Some(inputs.into()),
                    recovery: None,
                },
            )
            .expect("accept");
        (generation, completed(controller.run().await.expect("run")))
    }

    async fn restore(
        &self,
        controller: &mut CoordinatedRestart<LocalRestartExecutor>,
        generation: PlanGeneration,
    ) -> RestartReport {
        let recovery = RecoveryRecord::load(&recovery_record_path(&self.backup().root, generation))
            .expect("recovery record");
        let point = recovery.backup.recovery_point;
        let backup = self.backup();
        let restore = controller
            .restore_plan(&backup.root, recovery, backup.reserve)
            .expect("preflight and assemble the restore");
        let selected = controller
            .journal()
            .state()
            .selection
            .as_ref()
            .expect("target selection");
        assert_eq!(restore.source.digest, selected.build);
        for (slot, planned) in &restore.slots {
            assert_eq!(
                planned.source_configuration,
                selected.slots[slot].configuration
            );
        }
        let _generation = controller
            .accept(point, restore)
            .expect("accept the restore");
        completed(controller.run().await.expect("restore"))
    }

    async fn ledger(&self, controller: &mut CoordinatedRestart<LocalRestartExecutor>) -> Ledger {
        controller
            .executor_mut()
            .sample(&[canary()])
            .await
            .expect("ledger")
    }

    /// The ledger once it equals `expected`, read through the endpoints.
    async fn await_ledger(
        &self,
        controller: &mut CoordinatedRestart<LocalRestartExecutor>,
        expected: &Ledger,
    ) -> Ledger {
        let deadline = Instant::now() + BOOT_BUDGET;
        loop {
            if let Ok(ledger) = controller.executor_mut().sample(&[canary()]).await
                && ledger == *expected
            {
                return ledger;
            }
            assert!(
                Instant::now() < deadline,
                "the copies never served the ledger"
            );
            sleep(POLL).await;
        }
    }

    fn stop_all(&self) {
        let mut supervisor = Supervisor::new(self.launches.clone()).expect("supervisor");
        for launch in &self.launches {
            for occupant in supervisor.occupants(launch.slot).expect("occupants") {
                let _: StopReport = supervisor.stop(&occupant, STOP_GRACE).expect("stop");
            }
        }
    }
}

/// The ledger of `rounds`, each written with its tag.
fn expected(rounds: &[(u32, &str)]) -> Ledger {
    let entries = rounds
        .iter()
        .flat_map(|(round, tag)| {
            (round * MESSAGES_PER_ROUND..(round + 1) * MESSAGES_PER_ROUND).map(move |index| {
                let payload = format!("{tag}-{index}");
                let mut hasher = blake3::Hasher::new();
                let length = u64::try_from(payload.len()).expect("length");
                let _: &mut blake3::Hasher = hasher.update(&length.to_le_bytes());
                let _: &mut blake3::Hasher = hasher.update(payload.as_bytes());
                upgrade::restart::LedgerEntry {
                    offset: u64::from(index),
                    digest: upgrade::ids::Digest(*hasher.finalize().as_bytes()),
                }
            })
        })
        .collect();
    Ledger {
        partitions: vec![upgrade::restart::CanaryLedger {
            canary: canary(),
            entries,
        }],
    }
}

impl Drop for Reaper {
    fn drop(&mut self) {
        let mut survivors = Vec::new();
        let deadline = std::time::Instant::now() + STOP_GRACE;
        loop {
            let pids = processes_below(&self.root);
            if pids.is_empty() {
                break;
            }
            for pid in &pids {
                let _: Option<std::process::Output> = Command::new("kill")
                    .args(["-9", &pid.to_string()])
                    .output()
                    .ok();
            }
            if std::time::Instant::now() >= deadline {
                survivors = pids;
                break;
            }
            std::thread::sleep(POLL);
        }
        assert!(
            survivors.is_empty() || std::thread::panicking(),
            "servers survived the test: {survivors:?}"
        );
    }
}

/// Write round `round` of acknowledged messages tagged `tag`, creating the topic first.
async fn write_round(cluster: &Cluster, round: u32, tag: &str) {
    write_batch(cluster, round, tag, false).await;
}

async fn write_round_with_lost_reply(cluster: &Cluster, round: u32, tag: &str) {
    write_batch(cluster, round, tag, true).await;
}

async fn write_batch(cluster: &Cluster, round: u32, tag: &str, mut lose_reply: bool) {
    let deadline = Instant::now() + BOOT_BUDGET;
    let mut last = String::new();
    while Instant::now() < deadline {
        for endpoint in &cluster.endpoints {
            match try_write(endpoint, round, tag).await {
                Ok(()) if lose_reply => lose_reply = false,
                Ok(()) => return,
                Err(error) => last = format!("{}: {error}", endpoint.slot),
            }
        }
        sleep(POLL).await;
    }
    panic!("round {round} was never acknowledged: {last}");
}

async fn try_write(endpoint: &ClusterEndpoint, round: u32, tag: &str) -> Result<(), IggyError> {
    let client = TcpClient::create(Arc::new(TcpClientConfig {
        server_address: endpoint.tcp.clone(),
        tls_enabled: endpoint.tcp_tls.is_some(),
        tls_domain: endpoint
            .tcp_tls
            .as_ref()
            .map_or_else(String::new, |tls| tls.server_name.clone()),
        tls_ca_file: endpoint
            .tcp_tls
            .as_ref()
            .and_then(|tls| tls.ca_file.clone()),
        ..TcpClientConfig::default()
    }))?;
    client.connect().await?;
    let _: IdentityInfo = client.login_user(ROOT, ROOT).await?;
    let stream = Identifier::named(STREAM)?;
    let topic = Identifier::named(TOPIC)?;
    if client.get_stream(&stream).await?.is_none() {
        let _: StreamDetails = client
            .create_stream(STREAM, &StreamCreateOptions::default())
            .await?;
    }
    if client.get_topic(&stream, &topic).await?.is_none() {
        let options = TopicCreateOptions {
            partitions_count: Some(1),
            message_expiry: Some(IggyExpiry::NeverExpire),
            messages_required_to_save: Some(1),
            ..TopicCreateOptions::default()
        };
        let _: TopicDetails = client.create_topic(&stream, TOPIC, &options).await?;
    }
    let first = round * MESSAGES_PER_ROUND;
    let mut messages: Vec<IggyMessage> = (first..first + MESSAGES_PER_ROUND)
        .map(|index| IggyMessage::from_str(&format!("{tag}-{index}")).expect("message"))
        .collect();
    let producer = BatchProducer::new(1, 0, first).expect("one producer per canary");
    let reply = client
        .send_producer_messages(&stream, &topic, canary().partition, producer, &mut messages)
        .await?;
    let [confirmation] = reply.confirmations.as_slice() else {
        panic!("expected one canary confirmation for round {round}")
    };
    assert_eq!(
        confirmation.base_offset,
        u64::from(first),
        "round {round} changed its original offset on retry"
    );
    Ok(())
}

fn completed(outcome: RunOutcome) -> RestartReport {
    match outcome {
        RunOutcome::Completed(report) => report,
        other @ (RunOutcome::Cancelled(_) | RunOutcome::Halted(_)) => {
            panic!("the plan did not complete: {other:?}")
        }
    }
}

fn canary() -> Canary {
    Canary {
        stream: STREAM.to_owned(),
        topic: TOPIC.to_owned(),
        partition: 0,
    }
}

fn reported(server: &Path) -> PinnedBuild {
    let identity = Supervisor::executable_identity(server).expect("build identity");
    PinnedBuild {
        executable: identity.path,
        digest: identity.digest,
        identity: identity.release,
        proof: IdentityProof::Reported,
        configuration: None,
    }
}

/// A build that predates `--build-identity`, named by its catalog line and pinned by its bytes.
fn declared(server: &str, configuration: Option<&str>, wire: u32) -> PinnedBuild {
    let executable = PathBuf::from(env::var(server).unwrap_or_else(|_| panic!("missing {server}")));
    let identity: ReleaseIdentity = historical_identities()
        .expect("catalog")
        .into_iter()
        .find(|identity| identity.key.wire == WireRevision(wire))
        .unwrap_or_else(|| panic!("no catalog line for wire revision {wire}"));
    PinnedBuild {
        digest: digest_file(&executable).expect("digest"),
        executable,
        identity,
        proof: IdentityProof::Declared,
        configuration: configuration.map(|variable| {
            PathBuf::from(env::var(variable).unwrap_or_else(|_| panic!("missing {variable}")))
        }),
    }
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

fn install_file_roster(root: &Path, addresses: &[NodeAddresses], launches: &mut [SlotLaunch]) {
    let path = root.join("config.toml");
    let mut config = toml::from_str::<toml::Table>(include_str!("../../server/config.toml"))
        .expect("server config");
    let roster = addresses.iter().enumerate().map(|(index, address)| {
        let node = format!("name = 'node-{index}'\nreplica_id = {index}\nip = '127.0.0.1'\nports = {{tcp = {}, http = {}, tcp_replica = {}}}", address.tcp.port(),address.http.port(),address.replica.port());
        toml::from_str::<toml::Value>(&node).expect("roster node")
    }).collect();
    config["cluster"]["nodes"] = toml::Value::Array(roster);
    fs::write(&path, toml::to_string(&config).expect("encode config")).expect("save config");
    for slot in launches {
        slot.configuration = Some(path.clone());
        slot.environment
            .retain(|key, _| !key.starts_with("IGGY_CLUSTER_NODES_"));
        let _old = slot
            .environment
            .insert(CONFIG_PATH_VARIABLE.to_owned(), path.display().to_string());
    }
}

/// The launch of `slot` with the cluster roster the integration harness builds.
fn launch(
    root: &Path,
    addresses: &[NodeAddresses],
    slot: u8,
    build: &PinnedBuild,
    configuration: Option<&Path>,
) -> SlotLaunch {
    let data_directory = root.join(format!("node-{slot}"));
    fs::create_dir_all(&data_directory).expect("data directory");
    let own = &addresses[usize::from(slot)];
    let mut environment = BTreeMap::from([
        ("IGGY_CLUSTER_ENABLED".to_owned(), "true".to_owned()),
        ("IGGY_CLUSTER_NAME".to_owned(), "restart".to_owned()),
        (
            "IGGY_MESSAGE_BUS_RECONNECT_PERIOD".to_owned(),
            "100ms".to_owned(),
        ),
        ("IGGY_PATH".to_owned(), data_directory.display().to_string()),
        ("IGGY_TCP_ADDRESS".to_owned(), own.tcp.to_string()),
        ("IGGY_HTTP_ADDRESS".to_owned(), own.http.to_string()),
        ("IGGY_HTTP_ENABLED".to_owned(), "true".to_owned()),
        ("IGGY_QUIC_ENABLED".to_owned(), "false".to_owned()),
        ("IGGY_WEBSOCKET_ENABLED".to_owned(), "false".to_owned()),
        ("IGGY_ROOT_USERNAME".to_owned(), ROOT.to_owned()),
        ("IGGY_ROOT_PASSWORD".to_owned(), ROOT.to_owned()),
        ("IGGY_SHARDING_CPU_ALLOCATION".to_owned(), "2".to_owned()),
        ("IGGY_SHARDING_PIN_CORES".to_owned(), "false".to_owned()),
        ("IGGY_SHARD_RUNTIME_CAPACITY".to_owned(), "256".to_owned()),
    ]);
    if let Some(configuration) = configuration {
        let _: Option<String> = environment.insert(
            CONFIG_PATH_VARIABLE.to_owned(),
            configuration.display().to_string(),
        );
    }
    // Without it a coverage build writes its profile to the data directory, and the upgrade refuses a disk that no longer matches its backup.
    if let Ok(profile) = env::var(COVERAGE_PROFILE_VARIABLE) {
        let _: Option<String> = environment.insert(COVERAGE_PROFILE_VARIABLE.to_owned(), profile);
    }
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
        executable: build.executable.clone(),
        data_directory: data_directory.clone(),
        configuration: configuration.map(Path::to_path_buf),
        arguments: vec!["--replica-id".to_owned(), slot.to_string()],
        environment,
        working_directory: data_directory,
        log_file: root.join(format!("node-{slot}.log")),
    }
}

/// The processes whose working directory lies below `root`.
fn processes_below(root: &Path) -> Vec<u32> {
    let Ok(entries) = fs::read_dir("/proc") else {
        return Vec::new();
    };
    entries
        .filter_map(Result::ok)
        .filter_map(|entry| entry.file_name().to_str()?.parse::<u32>().ok())
        .filter(|pid| {
            fs::read_link(format!("/proc/{pid}/cwd")).is_ok_and(|cwd| cwd.starts_with(root))
        })
        .collect()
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

async fn verify_adoption(
    cluster: &Cluster,
    build: &PinnedBuild,
    selected: &selection::Selection,
    report: &RestartReport,
) {
    let mut executor = LocalRestartExecutor::new(cluster.settings()).expect("reopen supervisor");
    let slot = NodeSlot(0);
    assert_eq!(
        executor
            .occupants_for(slot, build, Some(selected))
            .await
            .expect("adopt"),
        vec![report.verified.processes[&slot]]
    );
    let mut stale = selected.clone();
    stale.epoch.0 += 1;
    assert!(
        executor
            .occupants_for(slot, build, Some(&stale))
            .await
            .is_err()
    );
    let mut wrong = selected.clone();
    wrong.slots.get_mut(&slot).expect("slot").root.disk.0 ^= 1;
    assert!(
        executor
            .occupants_for(slot, build, Some(&wrong))
            .await
            .is_err()
    );
    let mut log = cluster.settings();
    let unrelated = cluster.root.path().join("unrelated.log");
    let _copied = fs::copy(&log.launches[0].log_file, &unrelated).expect("duplicate old evidence");
    log.launches[0].log_file = unrelated;
    let mut stale_log = LocalRestartExecutor::new(log).expect("log change");
    assert!(
        stale_log
            .occupants_for(slot, build, Some(selected))
            .await
            .is_err()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn given_split_primaries_when_sampling_multiple_pages_should_keep_both_histories_through_failover()
 {
    let build = reported(&server_executable());
    let cluster = Cluster::start(&build, None);
    write_round(&cluster, 0, "before").await;
    let client = TcpClient::create(Arc::new(TcpClientConfig {
        server_address: cluster.endpoints[0].tcp.clone(),
        ..TcpClientConfig::default()
    }))
    .expect("client");
    client.connect().await.expect("connect");
    let _identity = client.login_user(ROOT, ROOT).await.expect("login");
    let stream = Identifier::named(STREAM).expect("stream");
    let name = "split-primaries";
    let topic = Identifier::named(name).expect("topic");
    let options = TopicCreateOptions {
        partitions_count: Some(6),
        replication_factor: Some(3),
        message_expiry: Some(IggyExpiry::NeverExpire),
        messages_required_to_save: Some(1),
        ..TopicCreateOptions::default()
    };
    let _created = client
        .create_topic(&stream, name, &options)
        .await
        .expect("create");
    let mut primaries = BTreeMap::new();
    let deadline = Instant::now() + BOOT_BUDGET;
    loop {
        primaries.clear();
        for partition_id in 0..6 {
            let request = GetPartitionRouteRequest {
                stream_id: identifier_to_wire(&stream).expect("stream"),
                topic_id: identifier_to_wire(&topic).expect("topic"),
                partition_id,
            };
            let reply = client
                .send_raw_with_response(GET_PARTITION_EPOCH_ROUTE_CODE, request.to_bytes())
                .await
                .expect("route");
            let route = PartitionEpochRouteResponse::decode_from(&reply).expect("route");
            let _found = primaries.insert(route.primary_replica, partition_id);
        }
        if primaries.len() >= 2 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "no split primary routes: {primaries:?}"
        );
        sleep(POLL).await;
    }
    let mut canaries = Vec::new();
    for partition in primaries.values().copied().take(2) {
        let mut messages: Vec<_> = (0..1002)
            .map(|id| IggyMessage::from_str(&format!("{partition}-{id}")).expect("message"))
            .collect();
        let _sent = client
            .send_messages(
                &stream,
                &topic,
                &Partitioning::partition_id(partition),
                &mut messages,
            )
            .await
            .expect("send");
        canaries.push(Canary {
            stream: STREAM.to_owned(),
            topic: name.to_owned(),
            partition,
        });
    }
    let mut executor = LocalRestartExecutor::new(cluster.settings()).expect("executor");
    let before = executor.sample(&canaries).await.expect("all canaries");
    assert_eq!(before.partitions.len(), 2);
    for partition in &before.partitions {
        assert_eq!(partition.entries.len(), 1002);
        assert!(
            partition
                .entries
                .iter()
                .enumerate()
                .all(|(index, entry)| usize::try_from(entry.offset) == Ok(index))
        );
    }
    assert_ne!(before.partitions[0].entries, before.partitions[1].entries);
    let primary = NodeSlot(*primaries.keys().next().expect("split primary"));
    let process = executor.occupants(primary).await.expect("occupant")[0];
    let _stopped = executor.stop(&process).await.expect("stop one primary");
    let failover_deadline = Instant::now() + BOOT_BUDGET;
    loop {
        match executor.sample(&canaries).await {
            Ok(after) => {
                assert_eq!(after, before);
                break;
            }
            Err(error) => assert!(Instant::now() < failover_deadline, "failover: {error}"),
        }
        sleep(POLL).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn given_one_copy_and_missing_metrics_when_checking_plans_should_block_both() {
    let build = reported(&server_executable());
    let cluster = Cluster::start(&build, None);
    write_round(&cluster, 0, "before").await;
    let client = TcpClient::create(Arc::new(TcpClientConfig {
        server_address: cluster.endpoints[0].tcp.clone(),
        ..TcpClientConfig::default()
    }))
    .unwrap();
    client.connect().await.unwrap();
    let _identity = client.login_user(ROOT, ROOT).await.unwrap();
    let _created = client
        .create_topic(
            &Identifier::named(STREAM).unwrap(),
            "one-copy",
            &TopicCreateOptions {
                partitions_count: Some(1),
                replication_factor: Some(1),
                message_expiry: Some(IggyExpiry::NeverExpire),
                ..TopicCreateOptions::default()
            },
        )
        .await
        .unwrap();
    let matrix = compiled_matrix().unwrap();
    let mut controller = cluster.controller(compiled_matrix().unwrap());
    let (slots, inputs) = cluster
        .inputs(&mut controller, &build, &build, StepMode::Rolling)
        .await;
    let full = assess(
        &matrix,
        &inputs.request,
        &inputs.observation,
        &inputs.control,
    )
    .unwrap();
    assert!(
        full.blockers
            .iter()
            .any(|block| block.kind == BlockerKind::GroupTooSmall),
        "{full:?}"
    );
    let settings = cluster.settings();
    let cluster_control = SdkClusterControl::new(
        settings.endpoints.clone(),
        settings.credentials.clone(),
        settings.call_timeout,
    )
    .unwrap();
    let mut executor = LocalExecutor::new(
        Supervisor::new(settings.launches.clone()).unwrap(),
        STOP_GRACE,
        POLL,
    );
    let observed = survey(&cluster_control, &mut executor).await.unwrap();
    let rolling = deployment_observation(&observed);
    let assessed = assess(&matrix, &inputs.request, &rolling, &inputs.control).unwrap();
    assert_eq!(
        rolling.committed_groups,
        inputs.observation.committed_groups
    );
    let processes: BTreeMap<_, _> = slots
        .iter()
        .map(|(slot, entry)| (*slot, entry.process.unwrap()))
        .collect();
    let plan = CoordinatedPlan {
        kind: CoordinatedKind::Restart,
        source: build.clone(),
        target: build.clone(),
        slots,
        backup: cluster.backup(),
        canaries: Vec::new(),
        assessment: Some(inputs.into()),
        recovery: None,
    };
    let mut unavailable = settings;
    unavailable.boot_budget = Duration::from_secs(3);
    for endpoint in &mut unavailable.endpoints {
        endpoint.metrics_path = "/missing-metrics".to_owned();
    }
    let missing = SdkClusterControl::new(
        unavailable.endpoints.clone(),
        unavailable.credentials.clone(),
        unavailable.call_timeout,
    )
    .unwrap();
    assert!(missing.node_evidence(NodeSlot(0)).await.is_err());
    let mut verifier = LocalRestartExecutor::new(unavailable).unwrap();
    let result = verifier
        .verify(&plan, &build, &processes, &Ledger::default())
        .await;
    cluster.stop_all();
    assert!(
        !assessed.is_executable() && result.is_err(),
        "roll executable={} and coordinated verify_ok={} despite missing evidence",
        assessed.is_executable(),
        result.is_ok()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn given_completed_voter_removal_when_planning_restart_should_support_surviving_disks() {
    let build = reported(&server_executable());
    let mut cluster = Cluster::start_with_auth(&build, None, true);
    let mut settings = cluster.settings();
    let control = SdkClusterControl::new(
        settings.endpoints.clone(),
        settings.credentials.clone(),
        settings.call_timeout,
    )
    .unwrap();
    let deadline = Instant::now() + BOOT_BUDGET;
    let before = loop {
        if let Ok(members) = control.members().await
            && members.members.len() == usize::from(VOTERS)
            && members.members.iter().all(|member| {
                member.disk.0 != 0 && member.health == upgrade::cluster_control::NodeHealth::Ready
            })
        {
            break members;
        }
        assert!(Instant::now() < deadline, "members did not bind");
        sleep(POLL).await;
    };
    let mut prior = LocalRestartExecutor::new(settings.clone()).unwrap();
    assert_eq!(prior.planned_slots(&build, &build).unwrap().len(), 3);
    let primary = before.observer.0;
    let removed = (primary + 1) % VOTERS;
    let client = TcpClient::create(Arc::new(TcpClientConfig {
        server_address: settings.endpoints[usize::from(primary)].tcp.clone(),
        ..TcpClientConfig::default()
    }))
    .unwrap();
    client.connect().await.unwrap();
    let _identity = client.login_user(ROOT, ROOT).await.unwrap();
    let removal = RemoveMetadataVoter {
        request_id: ClusterRequestId::generate().unwrap(),
        expected_revision: before.revision.0,
        node: ClusterNodeId::try_from(removed).unwrap(),
        primary_node: ClusterNodeId::try_from(primary).unwrap(),
    };
    let request = loop {
        match client.remove_metadata_voter(&removal).await {
            Ok(request) => break request,
            Err(
                IggyError::ClusterAdmissionRefused | IggyError::ClusterMetadataQuorumUnavailable,
            ) if Instant::now() < deadline => {
                let unchanged = control.members().await.unwrap();
                assert_eq!(unchanged.revision, before.revision);
                assert_eq!(unchanged.active_operation, None);
                assert_eq!(unchanged.members.len(), before.members.len());
                sleep(POLL).await;
            }
            Err(error) => panic!("voter removal failed: {error}"),
        }
    };
    loop {
        if let Ok(operation) = client
            .get_cluster_operation(
                ClusterOperationSelector::Operation(request.operation_id),
                &PageQuery::default(),
            )
            .await
            && operation.state == ClusterOperationState::Completed
        {
            break;
        }
        assert!(Instant::now() < deadline, "removal did not complete");
        sleep(POLL).await;
    }
    settings
        .endpoints
        .retain(|endpoint| endpoint.slot.0 != removed);
    settings.launches.retain(|launch| launch.slot.0 != removed);
    drop(client);
    drop(control);
    cluster.endpoints = settings.endpoints;
    cluster.launches = settings.launches;
    let mut controller = cluster.controller(compiled_matrix().unwrap());
    let planned = controller
        .executor_mut()
        .planned_slots(&build, &build)
        .expect("surviving disks after removal");
    assert_eq!(planned.len(), 2);
    assert!(!planned.contains_key(&NodeSlot(removed)));
    write_round(&cluster, 0, "before").await;
    let (_, report) = cluster.restart(&mut controller, &build, &build).await;
    assert_eq!(report.verified.ledger, expected(&[(0, "before")]));
    write_round(&cluster, 1, "after").await;
    assert_eq!(
        cluster.ledger(&mut controller).await,
        expected(&[(0, "before"), (1, "after")])
    );
    cluster.stop_all();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn given_a_promoted_voter_when_rehearsing_should_restart_every_original_and_joined_disk() {
    restart_after_admission(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn given_a_replacement_voter_when_rehearsing_should_restart_only_the_surviving_disks() {
    restart_after_admission(true).await;
}

async fn restart_after_admission(replace: bool) {
    let build = reported(&server_executable());
    let mut cluster = Cluster::start_with_auth(&build, None, true);
    write_round(&cluster, 0, "before").await;
    let settings = cluster.settings();
    let control = SdkClusterControl::new(
        settings.endpoints,
        settings.credentials,
        settings.call_timeout,
    )
    .expect("cluster control");
    let before = control.members().await.expect("members");
    let primary = before.observer.0;
    let client = TcpClient::create(Arc::new(TcpClientConfig {
        server_address: cluster.endpoints[usize::from(primary)].tcp.clone(),
        ..TcpClientConfig::default()
    }))
    .expect("client");
    client.connect().await.expect("connect");
    let _identity = client.login_user(ROOT, ROOT).await.expect("login");
    bind_new_disk(&mut cluster, &client, &build).await;
    let removed = (primary + 1) % VOTERS;
    complete_change(&client, primary, replace.then_some(removed)).await;
    if replace {
        cluster.endpoints.retain(|entry| entry.slot.0 != removed);
        cluster.launches.retain(|entry| entry.slot.0 != removed);
    }
    drop(client);
    drop(control);
    let joined = cluster
        .launches
        .last()
        .expect("joined launch")
        .data_directory
        .join("join.record");
    let stored = fs::read(&joined).expect("join record");
    let mut controller = cluster.controller(compiled_matrix().expect("matrix"));
    let (_, report) = cluster.restart(&mut controller, &build, &build).await;
    assert_eq!(report.verified.ledger, expected(&[(0, "before")]));
    assert_eq!(report.verified.processes.len(), cluster.launches.len());
    assert_eq!(fs::read(joined).expect("join record after restart"), stored);
    write_round(&cluster, 1, "after").await;
    assert_eq!(
        cluster.ledger(&mut controller).await,
        expected(&[(0, "before"), (1, "after")])
    );
    cluster.stop_all();
}

async fn bind_new_disk(cluster: &mut Cluster, client: &TcpClient, build: &PinnedBuild) {
    let before = client
        .get_cluster_members_page(&PageQuery::default())
        .await
        .expect("members page");
    let addresses = reserve_addresses().remove(0);
    let slot = ClusterNodeId::try_from(VOTERS).expect("spare slot");
    let secret = JoinGrantSecret::generate().expect("join secret");
    let admission = AdmitClusterNode {
        request_id: ClusterRequestId::generate().expect("request id"),
        expected_revision: before.revision,
        requested_slot: Some(slot),
        endpoint: ClusterNodeEndpoint {
            name: format!("node-{VOTERS}"),
            ip: "127.0.0.1".into(),
            tcp: addresses.tcp.port(),
            http: addresses.http.port(),
            quic: 0,
            websocket: 0,
            replica: addresses.replica.port(),
        },
        rack: None,
        grant_verifier: secret.verifier(before.cluster_id),
        expires_at: IggyTimestamp::from(IggyTimestamp::now().as_micros() + 3_600_000_000),
    };
    let committed = client
        .admit_cluster_node(&admission)
        .await
        .expect("admission");
    let seeds = before
        .members
        .items
        .iter()
        .map(|member| {
            member
                .endpoint
                .replica_target()
                .expect("replica target")
                .to_string()
        })
        .collect::<Vec<_>>()
        .join(",");
    let mut launch = cluster.launches[0].clone();
    launch.slot = NodeSlot(VOTERS);
    launch.arguments = vec!["--replica-id".into(), VOTERS.to_string()];
    launch.data_directory = cluster.root.path().join(format!("node-{VOTERS}"));
    launch.working_directory.clone_from(&launch.data_directory);
    launch.log_file = cluster.root.path().join(format!("node-{VOTERS}.log"));
    fs::create_dir(&launch.data_directory).expect("data directory");
    launch.environment.extend([
        (
            "IGGY_PATH".into(),
            launch.data_directory.display().to_string(),
        ),
        ("IGGY_TCP_ADDRESS".into(), addresses.tcp.to_string()),
        ("IGGY_HTTP_ADDRESS".into(), addresses.http.to_string()),
        ("IGGY_CLUSTER_JOIN_ENABLED".into(), "true".into()),
        (
            "IGGY_CLUSTER_JOIN_ENDPOINT".into(),
            addresses.replica.to_string(),
        ),
        (
            "IGGY_CLUSTER_JOIN_OPERATION_ID".into(),
            committed.operation_id.to_string(),
        ),
        ("IGGY_CLUSTER_JOIN_SEEDS".into(), format!("[{seeds}]")),
        ("IGGY_CLUSTER_JOIN_SECRET".into(), secret.expose_hex()),
    ]);
    let mut supervisor = Supervisor::new([launch.clone()]).expect("supervisor");
    let joined = supervisor
        .start(launch.slot, &build.executable, build.digest)
        .expect("start joined disk");
    await_bound_learner(client, &launch.data_directory, slot).await;
    let stopped = supervisor
        .stop(&joined, STOP_GRACE)
        .expect("close initial admission");
    assert!(!stopped.forced);
    let _secret = launch.environment.remove("IGGY_CLUSTER_JOIN_SECRET");
    let _reopened = Supervisor::new([launch.clone()])
        .expect("supervisor")
        .start(launch.slot, &build.executable, build.digest)
        .expect("restart on the admitted disk without a join secret");
    cluster.launches.push(launch);
    cluster.endpoints.push(ClusterEndpoint {
        slot: NodeSlot(VOTERS),
        tcp: addresses.tcp.to_string(),
        http: Some(format!("http://{}", addresses.http)),
        metrics_path: "/metrics".to_owned(),
        tcp_tls: None,
        http_tls: None,
    });
}

async fn await_bound_learner(client: &TcpClient, data_directory: &Path, slot: ClusterNodeId) {
    let deadline = Instant::now() + BOOT_BUDGET;
    loop {
        let current = client
            .get_cluster_members_page(&PageQuery::default())
            .await
            .expect("members page");
        if data_directory.join("join.record").is_file()
            && current.members.items.iter().any(|member| {
                member.node_id == slot && member.committed_role == ClusterCommittedRole::Learner
            })
        {
            return;
        }
        assert!(Instant::now() < deadline, "the new disk did not bind");
        sleep(POLL).await;
    }
}

async fn complete_change(client: &TcpClient, primary: u8, removed: Option<u8>) {
    let deadline = Instant::now() + BOOT_BUDGET;
    let request_id = ClusterRequestId::generate().expect("request id");
    let spare = ClusterNodeId::try_from(VOTERS).expect("spare slot");
    let change = loop {
        let expected_revision = client
            .get_cluster_members_page(&PageQuery::default())
            .await
            .expect("members page")
            .revision;
        let result = if let Some(departing) = removed {
            client
                .replace_cluster_node(&ReplaceClusterNode {
                    request_id,
                    expected_revision,
                    node_id: ClusterNodeId::try_from(departing).expect("departing slot"),
                    spare_node_id: spare,
                })
                .await
        } else {
            client
                .promote_metadata_voters(&PromoteMetadataVoters {
                    request_id,
                    expected_revision,
                    nodes: vec![spare],
                    primary_node: ClusterNodeId::try_from(primary).expect("primary slot"),
                })
                .await
        };
        match result {
            Ok(change) => break change,
            Err(
                IggyError::ClusterNodeStorageUnknown
                | IggyError::ClusterAdmissionRefused
                | IggyError::ClusterMetadataQuorumUnavailable
                | IggyError::ClusterRevisionChanged,
            ) if Instant::now() < deadline => sleep(POLL).await,
            Err(error) => panic!("membership change failed: {error}"),
        }
    };
    loop {
        let state = client
            .get_cluster_operation(
                ClusterOperationSelector::Operation(change.operation_id),
                &PageQuery::default(),
            )
            .await;
        if state
            .as_ref()
            .is_ok_and(|operation| operation.state == ClusterOperationState::Completed)
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "membership change did not complete: {state:?}"
        );
        sleep(POLL).await;
    }
}
