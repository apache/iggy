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

use super::common_move::{MOVE_BUDGET, activated_client, create_topic, send};
use super::membership_admin::admission;
use iggy::prelude::*;
use integration::harness::{TestHarness, TestServerConfig, cargo_bin_path};
use std::collections::HashMap;
use std::env;
use std::fmt::Write as _;
use std::fs;
use std::ops::Range;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::task::Poll;
use std::time::Duration;
use tokio::process::Command;
use tokio::time::{Instant, sleep};
use upgrade::deployment::Deployment;
use upgrade::journal::Terminal;
use upgrade::migrate::{self, Action, MigrationError};

const KEY: &str = "IGGY_CLUSTER_MIGRATION_ATTESTATION_KEY_FILE";

#[tokio::test]
async fn given_two_clusters_when_handing_over_should_open_the_destination_once() {
    let directory = tempfile::tempdir().expect("deployment directory");
    let path = directory.path();
    fs::write(path.join("password"), DEFAULT_ROOT_PASSWORD).expect("password");
    fs::set_permissions(path.join("password"), fs::Permissions::from_mode(0o600))
        .expect("owner-only password");
    let (mut source, source_path) = deployment(path, "source").await;
    let (target, target_path) = deployment(path, "target").await;
    let source_client = activated_client(&source).await;
    let target_client = activated_client(&target).await;
    let (stream, topic) = populate(&source_client).await;
    let producer = BatchProducer::new(7000, 2, 0).expect("producer");
    let mut batch = vec![IggyMessage::from_str("producer-0").expect("batch")];
    let accepted = source_client
        .send_producer_messages(&stream, &topic, 0, producer, &mut batch)
        .await
        .expect("source producer");
    assert_eq!(accepted.confirmations[0].base_offset, 8);
    let config = migration_settings(path, &target_path);
    expect_bootstrap_collision(path, &source_path, &config).await;
    let _completed = migrate::execute(&source_path, Action::Start(config))
        .await
        .expect("transfer");
    assert!(migrate::execute(&source_path, Action::Abort).await.is_err());
    let _completed = migrate::execute(&source_path, Action::Resume)
        .await
        .expect("already complete");
    let operation = target_client
        .get_cluster_operation(
            ClusterOperationSelector::Operation(
                migrate::opened_operation(&source_path).expect("opened operation"),
            ),
            &PageQuery::default(),
        )
        .await
        .expect("operation");
    assert_eq!(
        operation.migration.expect("import").phase,
        ClusterMigrationPhase::Opened
    );
    let mut retry = vec![IggyMessage::from_str("producer-0").expect("batch")];
    let restored = target_client
        .send_producer_messages(&stream, &topic, 0, producer, &mut retry)
        .await
        .expect("duplicate");
    assert_eq!(restored.confirmations[0].base_offset, 8);
    for (case, (id, epoch, sequence), expected) in [
        (
            "the next batch of the drained producer",
            (7000, 2, 1),
            Ok(9),
        ),
        (
            "an earlier session",
            (7000, 1, 2),
            Err(IggyError::ProducerEpochFenced),
        ),
        ("a restarted session", (7000, 3, 0), Ok(10)),
        ("a new producer", (7001, 0, 0), Ok(11)),
    ] {
        let producer = BatchProducer::new(id, epoch, sequence).expect("producer");
        let mut batch = vec![IggyMessage::from_str(case).expect("batch")];
        let sent = target_client
            .send_producer_messages(&stream, &topic, 0, producer, &mut batch)
            .await
            .map(|accepted| accepted.confirmations[0].base_offset);
        assert_eq!(sent, expected, "{case}");
    }
    send(&target_client, &stream, &topic, 0, 9..10).await;
    let topic_info = target_client
        .get_topic(&stream, &topic)
        .await
        .expect("read topic")
        .expect("imported topic");
    assert_eq!(topic_info.messages_count, 1_513);
    change_destination(&target_client, &target_path).await;
    for slot in 0..3 {
        source.node_mut(slot).expect_exit();
    }
    for _ in 0..2 {
        let _retired = migrate::execute(&source_path, Action::Retire)
            .await
            .expect("retire once");
    }
    for slot in 0..3 {
        let server = source.node_mut(slot);
        assert!(
            server
                .wait_for_exit(MOVE_BUDGET)
                .expect("retirement exit")
                .success()
        );
        assert!(!server.data_path().exists());
    }
    send(&target_client, &stream, &topic, 0, 9..10).await;
}

fn migration_settings(path: &Path, target_path: &Path) -> PathBuf {
    let config = path.join("migration.toml");
    fs::write(
        &config,
        format!(
            r#"destination = "{}"
recovery_window_seconds = 0
max_copy_lag_messages = 0
[users.{DEFAULT_ROOT_USERNAME}]
id = 100
username = "original-root"
password_file = "{}"
"#,
            target_path.display(),
            path.join("password").display()
        ),
    )
    .expect("migration settings");
    config
}

async fn populate(source_client: &IggyClient) -> (Identifier, Identifier) {
    create_topic(
        source_client,
        "orders",
        "paid",
        &TopicCreateOptions {
            partitions_count: Some(2),
            replication_factor: Some(3),
            durability: Durability::Persisted,
            consumer_offset_durability: Durability::Persisted,
            ..TopicCreateOptions::default()
        },
    )
    .await;
    let stream = Identifier::named("orders").expect("stream");
    let topic = Identifier::named("paid").expect("topic");
    send(source_client, &stream, &topic, 0, 0..8).await;
    send(source_client, &stream, &topic, 1, 0..750).await;
    send(source_client, &stream, &topic, 1, 750..1_500).await;
    (stream, topic)
}

async fn change_destination(client: &IggyClient, target_path: &Path) {
    let before = client
        .get_cluster_members_page(&PageQuery::default())
        .await
        .expect("destination members");
    let joining = client
        .admit_cluster_node(&admission(before.revision, "joiner.example.invalid"))
        .await
        .expect("admit a learner after handover");
    let after = client
        .get_cluster_members_page(&PageQuery::default())
        .await
        .expect("changed destination members");
    assert!(
        after
            .members
            .items
            .iter()
            .any(|member| member.node_id == joining.node_id)
    );
    let current = fs::read_to_string(target_path).expect("target settings");
    fs::write(
        target_path,
        current.replace(
            "restart_policies_disabled = true",
            "restart_policies_disabled = false",
        ),
    )
    .expect("independent destination settings");
}

async fn expect_bootstrap_collision(path: &Path, source_path: &Path, config: &Path) {
    let invalid = path.join("invalid.toml");
    let settings = fs::read_to_string(config).expect("migration settings");
    fs::write(
        &invalid,
        settings.replace("original-root", DEFAULT_ROOT_USERNAME),
    )
    .expect("collision");
    assert!(matches!(
        migrate::execute(source_path, Action::Start(invalid)).await,
        Err(migrate::MigrationError::InvalidProfile(_))
    ));
    let deployment = upgrade::deployment::Deployment::load(source_path).expect("source");
    assert!(!migrate::pending(&deployment).expect("no accepted plan"));
}

async fn deployment(path: &Path, name: &str) -> (TestHarness, PathBuf) {
    let settings = HashMap::from([
        ("IGGY_SHARDING_CPU_ALLOCATION".to_owned(), "2".to_owned()),
        ("IGGY_SHARD_RUNTIME_CAPACITY".to_owned(), "256".to_owned()),
        ("IGGY_METADATA_JOURNAL_SLOTS".to_owned(), "256".to_owned()),
        ("IGGY_CLUSTER_AUTH_ENABLED".to_owned(), "true".to_owned()),
        (
            "IGGY_CLUSTER_AUTH_SHARED_SECRET".to_owned(),
            format!("migration-{name}-test-secret-0123456789abcdef"),
        ),
    ]);
    let mut harness = TestHarness::builder()
        .test_name(format!("migration_{name}"))
        .cluster_nodes(3)
        .server(TestServerConfig::builder().extra_envs(settings).build())
        .build()
        .expect("harness");
    for slot in 0_u8..3 {
        let key = path.join(format!("{name}-{slot}.key"));
        fs::write(&key, hex::encode([slot + 1; 32])).expect("key");
        harness
            .node_mut(usize::from(slot))
            .add_env(KEY, key.to_string_lossy().into_owned());
    }
    let trimming = match name {
        "split-retention" => Some(1),
        "equal-retention" => Some(3),
        _ => None,
    };
    if let Some(trimming) = trimming {
        for node in 0..3 {
            harness.node_mut(node).add_env(
                "IGGY_DATA_MAINTENANCE_MESSAGES_CLEANER_ENABLED",
                (node < trimming).to_string(),
            );
            harness.node_mut(node).add_env(
                "IGGY_DATA_MAINTENANCE_MESSAGES_INTERVAL",
                "100ms".to_owned(),
            );
        }
    }
    harness.start().await.expect("start");
    let mut configuration = format!(
        r#"journal = "{}/{name}"
restart_policies_disabled = true
[cluster]
username = "{DEFAULT_ROOT_USERNAME}"
password = {{ source = "file", path = "{}/password" }}
activation_level = 2
replica_auth = true
"#,
        path.display(),
        path.display()
    );
    for (slot, server) in harness.all_servers().iter().enumerate() {
        let mut environment = server.preflight_envs(&HashMap::new());
        environment.retain(|name, _| name.starts_with("IGGY_"));
        writeln!(
            configuration,
            r#"[[slots]]
slot = {slot}
executable = "{}"
data_directory = "{}"
log_file = "{}/{name}-{slot}.log"
tcp = "{}"
http = "http://{}"
arguments = ["--replica-id", "{slot}"]
working_directory = "{}"
[slots.environment]
{}"#,
            cargo_bin_path("iggy-server").expect("server").display(),
            server.data_path().display(),
            path.display(),
            server.raw_tcp_addr().expect("tcp"),
            server.http_addr().expect("http"),
            std::env::current_dir().unwrap().display(),
            toml::to_string(&environment).expect("server launch settings")
        )
        .expect("slot");
    }
    let file = path.join(format!("{name}.toml"));
    fs::write(&file, configuration).expect("deployment");
    (harness, file)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum MigrationInterruption {
    Restart,
    Expired,
    Fenced,
    Verify,
    Abort,
    Verified,
}

#[tokio::test]
async fn given_a_fenced_transfer_when_the_destination_goes_offline_should_not_grant_on_resume() {
    verify_interruption(MigrationInterruption::Fenced).await;
}

#[tokio::test]
async fn given_an_opened_destination_when_a_learner_joins_should_verify_and_release_the_target() {
    verify_interruption(MigrationInterruption::Verify).await;
}

#[tokio::test]
async fn given_an_interrupted_transfer_when_the_abort_is_certified_should_remove_the_opening_key() {
    verify_interruption(MigrationInterruption::Abort).await;
}

#[tokio::test]
async fn given_a_completed_transfer_when_the_target_is_verified_should_remove_the_opening_key() {
    verify_interruption(MigrationInterruption::Verified).await;
}

#[tokio::test]
async fn given_a_sealed_transfer_when_the_supervisor_stays_gone_past_the_deadline_should_let_the_source_primary_abort()
 {
    verify_interruption(MigrationInterruption::Expired).await;
}

const CONTROLLER_FIXTURE: &str = "IGGY_TEST_MIGRATION_CONTROLLER_DIRECTORY";
// The supervisor seals with a one minute budget. The source primary checks it on its own clock.
const PAUSE_EXPIRY: Duration = Duration::from_secs(90);

#[tokio::test]
async fn given_a_sealed_transfer_when_the_controller_process_dies_should_resume_the_same_operation()
{
    if let Some(directory) = env::var_os(CONTROLLER_FIXTURE) {
        let path = PathBuf::from(directory);
        let result = migrate::execute(
            &path.join("source.toml"),
            Action::Start(path.join("migration.toml")),
        )
        .await;
        panic!("child must be interrupted before its first transfer returns: {result:?}");
    }
    verify_interruption(MigrationInterruption::Restart).await;
}

async fn stop_after_seal(path: &Path, deployment: &Deployment) {
    let mut child=Command::new(env::current_exe().expect("test binary"))
        .args(["--exact","cluster::migration::given_a_sealed_transfer_when_the_controller_process_dies_should_resume_the_same_operation","--nocapture"])
        .env(CONTROLLER_FIXTURE,path)
        .kill_on_drop(true).spawn().expect("spawn controller");
    let deadline = Instant::now() + MOVE_BUDGET;
    loop {
        if let Some(exit) = child.try_wait().expect("controller status") {
            panic!("controller exited before the seal was recorded: {exit}");
        }
        let status = migrate::summary(deployment)
            .expect("journal")
            .unwrap_or_default();
        if status.contains("Latest step Finish.") || status.contains("Latest step Prepare.") {
            child.kill().await.expect("interrupt sealed transfer");
            break;
        }
        assert!(
            Instant::now() < deadline,
            "controller failed to reach sealed transfer: {status}"
        );
        sleep(Duration::from_millis(5)).await;
    }
}

fn signing_key(path: &Path) -> PathBuf {
    fs::read_dir(path.join("source/migration"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.extension().is_some_and(|ext| ext == "key"))
        .expect("migration signing key")
}

async fn interrupt_transfer(
    point: MigrationInterruption,
    path: &Path,
    source_path: &Path,
    config: PathBuf,
    summary: impl Fn() -> String,
) -> (Option<Result<Terminal, MigrationError>>, PathBuf) {
    let mut migration = Box::pin(migrate::execute(source_path, Action::Start(config)));
    let mut held_key = None;
    let stopped = std::future::poll_fn(|context| {
        let outcome = migration.as_mut().poll(context);
        let step = summary();
        if point == MigrationInterruption::Verify && step.contains("Latest step Verify.") {
            assert!(
                outcome.is_pending(),
                "must interrupt the verification request"
            );
            return Poll::Ready(None);
        }
        if held_key.is_none() && step.contains("Latest step Copy.") {
            let key = signing_key(path);
            if point == MigrationInterruption::Fenced || point == MigrationInterruption::Abort {
                fs::rename(&key, path.join("held")).unwrap();
            }
            held_key = Some(key);
        }
        outcome.map(Some)
    })
    .await;
    drop(migration);
    let key = held_key.unwrap_or_else(|| {
        panic!(
            "the supervisor stopped before copying: {stopped:?}, {}",
            summary()
        )
    });
    (stopped, key)
}

async fn probe_write(
    client: &IggyClient,
    stream: &Identifier,
    topic: &Identifier,
) -> Result<(), IggyError> {
    let mut messages = vec![IggyMessage::from_str("probe").unwrap()];
    client
        .send_messages(stream, topic, &Partitioning::partition_id(0), &mut messages)
        .await
        .map(drop)
}

async fn verify_interruption(point: MigrationInterruption) {
    let directory = tempfile::tempdir().expect("deployment directory");
    let path = directory.path();
    fs::write(path.join("password"), DEFAULT_ROOT_PASSWORD).expect("password");
    fs::set_permissions(path.join("password"), fs::Permissions::from_mode(0o600))
        .expect("owner-only password");
    let (source, source_path) = deployment(path, "source").await;
    let (mut target, target_path) = deployment(path, "target").await;
    let source_client = activated_client(&source).await;
    let target_client = activated_client(&target).await;
    let (stream, topic) = populate(&source_client).await;
    let config = migration_settings(path, &target_path);

    let source_deployment = Deployment::load(&source_path).unwrap();
    let target_deployment = Deployment::load(&target_path).unwrap();
    let summary = || {
        migrate::summary(&source_deployment)
            .unwrap()
            .unwrap_or_default()
    };
    let write = || probe_write(&source_client, &stream, &topic);
    if matches!(
        point,
        MigrationInterruption::Expired | MigrationInterruption::Restart
    ) {
        verify_seal_interruption(
            point,
            path,
            &source_path,
            &source_deployment,
            &source_client,
            &target_client,
            (&stream, &topic),
        )
        .await;
        return;
    }
    if point == MigrationInterruption::Abort {
        assert_eq!(
            produce_batch(&source_client, &stream, &topic, 0).await,
            Ok(8)
        );
    }
    let (stopped, key) = interrupt_transfer(point, path, &source_path, config, summary).await;
    if point == MigrationInterruption::Verified {
        assert_eq!(stopped.unwrap().unwrap(), Terminal::Completed);
        assert!(migrate::ensure_available(&target_deployment).is_ok());
        assert!(
            !key.exists(),
            "opening key still present after verification and release"
        );
        return;
    }
    if point == MigrationInterruption::Verify {
        assert!(stopped.is_none());
        change_destination(&target_client, &target_path).await;
        send(&target_client, &stream, &topic, 0, 8..9).await;
        let resumed = migrate::execute(&source_path, Action::Resume).await;
        assert!(
            matches!(resumed, Ok(Terminal::Completed)),
            "admitting one learner stranded verification"
        );
        assert!(migrate::ensure_available(&target_deployment).is_ok());
        return;
    }
    assert!(matches!(
        stopped.unwrap(),
        Err(MigrationError::InputChanged(_))
    ));
    assert!(summary().contains("Latest step Fence."), "{}", summary());
    assert_eq!(write().await, Err(IggyError::ClusterOperationActive));
    fs::rename(path.join("held"), &key).unwrap();
    if point == MigrationInterruption::Abort {
        verify_abort_after_fence(
            &source_path,
            &source_deployment,
            &target_deployment,
            &source_client,
            (&stream, &topic),
            &key,
        )
        .await;
        return;
    }
    verify_fenced_destination_loss(
        &mut target,
        &source_path,
        &source_client,
        (&stream, &topic),
        &key,
    )
    .await;
}

async fn verify_fenced_destination_loss(
    target: &mut TestHarness,
    source_path: &Path,
    source_client: &IggyClient,
    (stream, topic): (&Identifier, &Identifier),
    key: &Path,
) {
    target
        .kill_cluster()
        .expect("stop every destination process");
    // A dropped destination cannot be told apart from a permanent loss on
    // one attempt, so the grant step reports it unreachable rather than
    // granting or cancelling. The source primary unfences itself once the
    // seal pause budget expires, and the resume after that cancels cleanly.
    let resumed = migrate::execute(source_path, Action::Resume).await;
    assert!(
        matches!(resumed, Err(MigrationError::Unreachable { .. })),
        "a lost destination must not grant or cancel on the first resume: {resumed:?}"
    );
    let deadline = Instant::now() + PAUSE_EXPIRY;
    while probe_write(source_client, stream, topic).await.is_err() {
        assert!(
            Instant::now() < deadline,
            "the source primary kept the pause past its deadline"
        );
        sleep(Duration::from_millis(250)).await;
    }
    assert_eq!(
        migrate::execute(source_path, Action::Resume).await.unwrap(),
        Terminal::Cancelled
    );
    probe_write(source_client, stream, topic)
        .await
        .expect("the source resumes after destination loss");
    assert!(!key.exists());
}

async fn verify_abort_after_fence(
    source_path: &Path,
    source_deployment: &Deployment,
    target_deployment: &Deployment,
    source_client: &IggyClient,
    (stream, topic): (&Identifier, &Identifier),
    key: &Path,
) {
    assert_eq!(
        migrate::execute(source_path, Action::Abort).await.unwrap(),
        Terminal::Cancelled
    );
    probe_write(source_client, stream, topic)
        .await
        .expect("unsealed source");
    assert_eq!(
        produce_batch(source_client, stream, topic, 0).await,
        Ok(8),
        "the source keeps its producer history after the abort"
    );
    assert_eq!(produce_batch(source_client, stream, topic, 1).await, Ok(10));
    migrate::ensure_available(source_deployment).expect("released source");
    migrate::ensure_available(target_deployment).expect("released target");
    assert!(
        !key.exists(),
        "opening key still present after certified abort and release"
    );
}

async fn produce_batch(
    client: &IggyClient,
    stream: &Identifier,
    topic: &Identifier,
    sequence: u32,
) -> Result<u64, IggyError> {
    let producer = BatchProducer::new(7000, 2, sequence).expect("producer");
    let mut batch = vec![IggyMessage::from_str("producer-batch").expect("batch")];
    client
        .send_producer_messages(stream, topic, 0, producer, &mut batch)
        .await
        .map(|accepted| accepted.confirmations[0].base_offset)
}

async fn verify_seal_interruption(
    point: MigrationInterruption,
    path: &Path,
    source_path: &Path,
    source_deployment: &Deployment,
    source_client: &IggyClient,
    target_client: &IggyClient,
    (stream, topic): (&Identifier, &Identifier),
) {
    stop_after_seal(path, source_deployment).await;
    let key = signing_key(path);
    assert_eq!(
        probe_write(source_client, stream, topic).await,
        Err(IggyError::ClusterOperationActive)
    );
    if point == MigrationInterruption::Expired {
        let deadline = Instant::now() + PAUSE_EXPIRY;
        while probe_write(source_client, stream, topic).await.is_err() {
            assert!(
                Instant::now() < deadline,
                "the source primary kept the pause past its deadline"
            );
            sleep(Duration::from_millis(250)).await;
        }
        assert_eq!(
            migrate::execute(source_path, Action::Resume).await.unwrap(),
            Terminal::Cancelled
        );
        probe_write(source_client, stream, topic)
            .await
            .expect("the source stays writable");
        migrate::ensure_available(source_deployment).expect("released source");
        assert!(!key.exists());
        return;
    }
    assert_eq!(
        migrate::execute(source_path, Action::Resume).await.unwrap(),
        Terminal::Completed
    );
    assert_eq!(
        probe_write(source_client, stream, topic).await,
        Err(IggyError::ClusterMigrated)
    );
    assert!(!key.exists());
    send(target_client, stream, topic, 0, 8..9).await;
    let info = target_client
        .get_topic(stream, topic)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(info.messages_count, 1509);
}

#[tokio::test]
async fn given_different_retention_starts_when_sealing_should_not_strand_the_source() {
    let directory = tempfile::tempdir().expect("deployment directory");
    let path = directory.path();
    fs::write(path.join("password"), DEFAULT_ROOT_PASSWORD).expect("password");
    fs::set_permissions(path.join("password"), fs::Permissions::from_mode(0o600))
        .expect("owner-only password");
    let (source, source_path) = deployment(path, "split-retention").await;
    let (target, target_path) = deployment(path, "target").await;
    let source_client = activated_client(&source).await;
    let _target_client = activated_client(&target).await;
    let (stream, topic, starts) = expire_leading_segments(&source, &source_client, 2, |starts| {
        starts[0].is_some_and(|start| start > 0)
    })
    .await;
    assert_eq!(&starts[1..], &[Some(0), Some(0)]);
    let config = migration_settings(path, &target_path);

    let attempted = migrate::execute(&source_path, Action::Start(config)).await;
    assert_eq!(attempted.unwrap(), Terminal::Cancelled);
    send(&source_client, &stream, &topic, 0, 21..22).await;
    migrate::ensure_available(&Deployment::load(&source_path).unwrap()).unwrap();
}

#[tokio::test]
async fn given_equal_retention_starts_when_migrating_should_import_the_retained_suffix() {
    migrate_expired_source(2, 21..22).await;
}

#[tokio::test]
async fn given_a_source_whose_every_message_expired_when_migrating_should_continue_at_its_next_offset()
 {
    migrate_expired_source(2, 21..21).await;
}

#[tokio::test]
async fn given_a_source_that_expired_only_its_first_message_when_migrating_should_continue_after_it()
 {
    migrate_expired_source(0, 1..1).await;
}

/// Migrate a source whose three voters expired every message that
/// [`expire_leading_segments`] sent with `large_batches`, after `suffix` was
/// sent to it, and check that the destination serves `suffix` at the source's
/// offsets and takes the next message at the offset after it.
async fn migrate_expired_source(large_batches: usize, suffix: Range<u32>) {
    let directory = tempfile::tempdir().expect("deployment directory");
    let path = directory.path();
    fs::write(path.join("password"), DEFAULT_ROOT_PASSWORD).expect("password");
    fs::set_permissions(path.join("password"), fs::Permissions::from_mode(0o600))
        .expect("owner-only password");
    let (source, source_path) = deployment(path, "equal-retention").await;
    let (target, target_path) = deployment(path, "target").await;
    let source_client = activated_client(&source).await;
    let target_client = activated_client(&target).await;
    // Each voter trims at its own pace, so the first offsets they keep
    // settle only once every message expired.
    let first_kept = Some(u64::from(suffix.start));
    let (stream, topic, _) =
        expire_leading_segments(&source, &source_client, large_batches, |starts| {
            *starts == [first_kept; 3]
        })
        .await;
    if !suffix.is_empty() {
        send(&source_client, &stream, &topic, 0, suffix.clone()).await;
    }
    let config = migration_settings(path, &target_path);

    // The floor rises on a cleaner pass after the trim, so an export that
    // starts before it is refused and the operator starts again.
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let attempted = migrate::execute(&source_path, Action::Start(config.clone())).await;
        match attempted.unwrap() {
            Terminal::Completed => break,
            Terminal::Cancelled => {
                assert!(
                    Instant::now() < deadline,
                    "the floor never covered the trim"
                );
                sleep(Duration::from_millis(500)).await;
            }
        }
    }
    // The fence resumes the destination at the source's next offset whether
    // or not the suffix was copied, so only a read proves the copy.
    if !suffix.is_empty() {
        expect_imported_suffix(&target_client, &stream, &topic, suffix.clone()).await;
    }
    send(
        &target_client,
        &stream,
        &topic,
        0,
        suffix.end..suffix.end + 1,
    )
    .await;
    let imported = target_client
        .get_topic(&stream, &topic)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(imported.partitions[0].current_offset, u64::from(suffix.end));
}

/// Poll partition 0 until it serves `suffix`, the messages [`send`] gave the
/// source after its trim, at the offsets the source assigned them.
async fn expect_imported_suffix(
    client: &IggyClient,
    stream: &Identifier,
    topic: &Identifier,
    suffix: Range<u32>,
) {
    let sent = suffix
        .clone()
        .map(|index| (u64::from(index), format!("0-{index}").into_bytes()))
        .collect::<Vec<_>>();
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let polled = client
            .poll_messages(
                stream,
                topic,
                0,
                &Consumer::default(),
                &PollingStrategy::offset(u64::from(suffix.start)),
                PollOptions {
                    count: suffix.end - suffix.start + 1,
                    ..PollOptions::default()
                },
            )
            .await;
        if let Ok(polled) = polled
            && !polled.messages.is_empty()
        {
            let served = polled
                .messages
                .iter()
                .map(|message| (message.header.offset, message.payload.to_vec()))
                .collect::<Vec<_>>();
            assert_eq!(served, sent, "the destination serves the source's suffix");
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the destination never served the suffix {suffix:?}"
        );
        sleep(Duration::from_millis(100)).await;
    }
}

/// Send one small message and then `large_batches` batches of about one
/// segment each to one partition of a three-replica topic, expire its
/// messages until the first offsets the nodes keep pass `trimmed` and turn
/// retention off again, as a migration requires. Returns the first offsets
/// once retention is off.
async fn expire_leading_segments(
    source: &TestHarness,
    client: &IggyClient,
    large_batches: usize,
    trimmed: impl Fn(&[Option<u64>; 3]) -> bool,
) -> (Identifier, Identifier, [Option<u64>; 3]) {
    let (stream_id, topic_id) = create_topic(
        client,
        "orders",
        "paid",
        &TopicCreateOptions {
            partitions_count: Some(1),
            segment_size: Some(IggyByteSize::from(1_048_576_u64)),
            messages_required_to_save: Some(1),
            replication_factor: Some(3),
            durability: Durability::Persisted,
            consumer_offset_durability: Durability::Persisted,
            ..TopicCreateOptions::default()
        },
    )
    .await;
    let stream = Identifier::named("orders").expect("stream");
    let topic = Identifier::named("paid").expect("topic");

    send(client, &stream, &topic, 0, 0..1).await;
    for _ in 0..large_batches {
        let mut batch = (0..10)
            .map(|_| IggyMessage::from_str(&"A".repeat(105_000)).unwrap())
            .collect::<Vec<_>>();
        client
            .send_messages(&stream, &topic, &Partitioning::partition_id(0), &mut batch)
            .await
            .unwrap();
    }
    let starts = || {
        [0, 1, 2].map(|node| {
            let directory = source.node(node).data_path().join(format!(
                "streams/{stream_id}/topics/{topic_id}/partitions/0"
            ));
            fs::read_dir(directory)
                .unwrap()
                .filter_map(|entry| {
                    let path = entry.ok()?.path();
                    if path.extension()?.to_str()? != "log" {
                        return None;
                    }
                    path.file_stem()?.to_str()?.parse::<u64>().ok()
                })
                .min()
        })
    };
    let deadline = Instant::now() + Duration::from_secs(30);
    while starts() != [Some(0), Some(0), Some(0)] {
        assert!(Instant::now() < deadline, "missing segments {:?}", starts());
        sleep(Duration::from_millis(100)).await;
    }
    let set_expiry = async |message_expiry| {
        client
            .update_topic(
                &stream,
                &topic,
                &TopicUpdateOptions {
                    message_expiry: Some(message_expiry),
                    ..TopicUpdateOptions::default()
                },
            )
            .await
            .unwrap();
    };
    set_expiry(IggyExpiry::ExpireDuration(IggyDuration::from(
        Duration::from_millis(100),
    )))
    .await;
    let deadline = Instant::now() + Duration::from_secs(45);
    while !trimmed(&starts()) {
        assert!(
            Instant::now() < deadline,
            "cleaner did not trim {:?}",
            starts()
        );
        sleep(Duration::from_millis(100)).await;
    }
    set_expiry(IggyExpiry::NeverExpire).await;
    let starts = starts();
    eprintln!("retention off, first segment offsets {starts:?}");
    (stream, topic, starts)
}
