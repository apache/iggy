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
use std::fmt::Write as _;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use upgrade::migrate::{self, Action};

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
    create_topic(
        &source_client,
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
    send(&source_client, &stream, &topic, 0, 0..8).await;
    send(&source_client, &stream, &topic, 1, 0..750).await;
    send(&source_client, &stream, &topic, 1, 750..1_500).await;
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
    send(&target_client, &stream, &topic, 0, 8..9).await;
    let topic_info = target_client
        .get_topic(&stream, &topic)
        .await
        .expect("read topic")
        .expect("imported topic");
    assert_eq!(topic_info.messages_count, 1_509);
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
