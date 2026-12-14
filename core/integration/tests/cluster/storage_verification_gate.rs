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

use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::time::Duration;

use bytes::Bytes;
use iggy::prelude::*;
use iggy_binary_protocol::WireEncode;
use iggy_binary_protocol::codes::GET_STREAMS_CODE;
use iggy_binary_protocol::primitives::page::WirePageQuery;
use iggy_binary_protocol::requests::streams::GetStreamsRequest;
use integration::harness::{TestHarness, TestServerConfig, disk, resolve_config_paths};
use reqwest::StatusCode;
use serde_json::json;
use serial_test::parallel;
use tokio::time::{Instant, sleep};

use super::{STORAGE_REVISION_PENDING, storage_revision, wait_for_proven_storage};
use crate::server::http_client::{HttpClient, node_url};

const NODES: usize = 3;
const STREAM_BEFORE_REBOOT: &str = "verification-before-reboot";
const STREAM_WHILE_UNPROVEN: &str = "verification-while-unproven";
/// Shared by every node, so a bearer issued before the reboot still verifies.
const JWT_SECRET: &str = "storage-verification-gate-jwt-secret-0123456789";
const STORAGE_IDENTITY_FILE: &str = "storage.identity";
const INCARNATION_MARKER: &str = "The disk of this node has storage incarnation ";
const BOOT_TIMEOUT: Duration = Duration::from_secs(30);
const PROOF_TIMEOUT: Duration = Duration::from_secs(60);
/// Long enough for a held read to give up on the replica, short enough that
/// the cut window stays small.
const READ_DEADLINE: Duration = Duration::from_secs(5);
const POLL_INTERVAL: Duration = Duration::from_millis(200);

/// Cutting the replica links keeps the rebooted voter from the fresh peer
/// replies that prove its disk, while its client listeners stay reachable.
#[tokio::test(flavor = "multi_thread")]
#[parallel]
async fn given_a_rebooted_voter_cut_off_from_its_peers_when_reading_should_refuse_until_the_peers_prove_its_disk()
 {
    let mut harness = relayed_cluster();
    harness.start().await.expect("start the cluster");
    let client = harness.tcp_root_client().await.expect("root client");
    client
        .create_stream(STREAM_BEFORE_REBOOT, &StreamCreateOptions::default())
        .await
        .expect("create the stream before the reboot");
    let leader = disk::leader_node_index(&harness).await;
    let rebooted = (1..NODES)
        .find(|node| *node != leader)
        .expect("a backup other than the client's node");
    let data_path = harness.node(rebooted).data_path();

    let streams = wait_for_replica_streams(&client, rebooted).await;
    assert!(names_stream(&streams, STREAM_BEFORE_REBOOT));
    let http = HttpClient::login_root_no_redirect(node_url(&harness, rebooted)).await;
    let stream_path = format!("/streams/{STREAM_BEFORE_REBOOT}");
    assert_eq!(http.get(&stream_path).await.status(), StatusCode::OK);
    let proven_before = storage_revision(&data_path).expect("a proven storage revision");
    assert_ne!(proven_before, STORAGE_REVISION_PENDING);

    harness
        .isolate_node(rebooted)
        .expect("cut the replica links of the voter");
    harness.stop_node(rebooted).expect("stop the voter");
    harness.start_node(rebooted).expect("start the voter");
    wait_until_listening(&http).await;
    assert_eq!(
        storage_revision(&data_path),
        Some(STORAGE_REVISION_PENDING),
        "a rebooted voter records its storage as unproven before recovery"
    );

    assert_eq!(
        http.refresh(&http.token).await.status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    let snapshot = json!({"compression": SnapshotCompression::Stored, "snapshot_types": [SystemSnapshotType::Test]});
    assert_eq!(http.get("/cluster/metadata").await.status(), StatusCode::OK);
    assert_eq!(
        http.get("/metrics").await.status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(
        http.post_json("/snapshot", &snapshot).await.status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    let refused = client
        .send_binary_request_to_replica_with_deadline(
            GET_STREAMS_CODE,
            first_streams_page(),
            replica_id(rebooted),
            std::time::Instant::now() + READ_DEADLINE,
        )
        .await
        .expect_err("an unproven voter refuses a binary read");
    assert_eq!(
        refused.as_code(),
        IggyError::TransientNotAccepted.as_code(),
        "{refused}"
    );
    assert_eq!(
        http.get(&stream_path).await.status(),
        StatusCode::SERVICE_UNAVAILABLE,
        "an unproven voter refuses an HTTP read of a stream it holds on disk"
    );
    assert_eq!(
        http.client
            .post(http.url("/users/login"))
            .json(&json!({
                "username": DEFAULT_ROOT_USERNAME,
                "password": DEFAULT_ROOT_PASSWORD,
            }))
            .send()
            .await
            .expect("login request")
            .status(),
        StatusCode::SERVICE_UNAVAILABLE,
        "an unproven voter refuses to check credentials against its disk"
    );
    assert_eq!(
        http.get_anonymous("/ping").await.status(),
        StatusCode::OK,
        "the refusals come from a running node"
    );
    assert_eq!(
        http.get_anonymous("/ready").await.status(),
        StatusCode::SERVICE_UNAVAILABLE,
        "an unproven voter must stay out of client traffic"
    );
    client
        .create_stream(STREAM_WHILE_UNPROVEN, &StreamCreateOptions::default())
        .await
        .expect("the other two voters keep committing");
    assert_eq!(
        storage_revision(&data_path),
        Some(STORAGE_REVISION_PENDING),
        "without its peers the voter cannot prove its storage"
    );

    harness
        .heal_node(rebooted)
        .expect("restore the replica links of the voter");
    wait_for_proven_storage(&data_path).await;
    let streams = wait_for_replica_streams(&client, rebooted).await;
    assert!(names_stream(&streams, STREAM_BEFORE_REBOOT));
    assert!(
        names_stream(&streams, STREAM_WHILE_UNPROVEN),
        "the reopened voter serves what its peers committed while it was unproven"
    );
    wait_for_http_status(
        &http,
        &format!("/streams/{STREAM_WHILE_UNPROVEN}"),
        StatusCode::OK,
    )
    .await;
    let relogged = HttpClient::login_root_no_redirect(node_url(&harness, rebooted)).await;
    assert_eq!(
        relogged.refresh(&relogged.token).await.status(),
        StatusCode::OK
    );
    assert_eq!(relogged.get("/metrics").await.status(), StatusCode::OK);
    assert_eq!(
        relogged.get_anonymous("/ready").await.status(),
        StatusCode::OK
    );
    assert_eq!(
        relogged.post_json("/snapshot", &snapshot).await.status(),
        StatusCode::OK
    );
    assert_eq!(relogged.get(&stream_path).await.status(), StatusCode::OK);
}

/// A whole copy of a stopped voter's data directory is the same logical disk.
/// The operator fences the original, and the copy rejoins under the identity
/// it carries.
#[tokio::test(flavor = "multi_thread")]
#[parallel]
async fn given_a_full_copy_of_a_voter_disk_when_the_voter_boots_from_it_should_keep_its_identity_and_rejoin()
 {
    let mut harness = relayed_cluster();
    harness.start().await.expect("start the cluster");
    let client = harness.tcp_root_client().await.expect("root client");
    client
        .create_stream(STREAM_BEFORE_REBOOT, &StreamCreateOptions::default())
        .await
        .expect("create the stream before the copy");
    let leader = disk::leader_node_index(&harness).await;
    let cloned = (1..NODES)
        .find(|node| *node != leader)
        .expect("a backup other than the client's node");
    let data_path = harness.node(cloned).data_path();
    wait_for_replica_streams(&client, cloned).await;
    let original_boot = harness.node(cloned).stdout_plain();
    let incarnation = logged_incarnation(&original_boot).expect("the boot logs its disk");

    harness.stop_node(cloned).expect("stop the voter");
    let identity = fs::read(data_path.join(STORAGE_IDENTITY_FILE)).expect("storage identity");
    let images = tempfile::tempdir_in(data_path.parent().expect("test directory"))
        .expect("disk image directory");
    let copy = images.path().join("copy");
    copy_directory(&data_path, &copy);
    fs::rename(&data_path, images.path().join("original")).expect("fence the original disk");
    fs::rename(&copy, &data_path).expect("put the copy in place");
    harness.start_node(cloned).expect("boot from the copy");

    let streams = wait_for_replica_streams(&client, cloned).await;
    assert!(names_stream(&streams, STREAM_BEFORE_REBOOT));
    let copy_boot = output_since(harness.node(cloned).stdout_plain(), &original_boot);
    assert_eq!(
        logged_incarnation(&copy_boot),
        Some(incarnation),
        "the copy boots under the identity of the disk it copies"
    );
    assert_eq!(
        fs::read(data_path.join(STORAGE_IDENTITY_FILE)).expect("storage identity"),
        identity,
        "booting from the copy mints no identity"
    );
    assert!(
        storage_revision(&data_path).is_some_and(|revision| revision != STORAGE_REVISION_PENDING),
        "the copy proved its storage through its peers"
    );
}

fn relayed_cluster() -> TestHarness {
    let overrides = HashMap::from([
        ("sharding.cpu_allocation".to_owned(), "0..2".to_owned()),
        ("http.jwt.encoding_secret".to_owned(), JWT_SECRET.to_owned()),
        ("http.jwt.decoding_secret".to_owned(), JWT_SECRET.to_owned()),
    ]);
    let extra_envs = resolve_config_paths(&overrides).expect("valid server config paths");
    TestHarness::builder()
        .server(TestServerConfig::builder().extra_envs(extra_envs).build())
        .cluster_nodes(NODES)
        .peer_relays()
        .build()
        .expect("build the harness")
}

fn first_streams_page() -> Bytes {
    GetStreamsRequest {
        page: WirePageQuery::default(),
    }
    .to_bytes()
}

fn replica_id(node: usize) -> u8 {
    u8::try_from(node).expect("a roster index fits a replica id")
}

fn names_stream(reply: &[u8], name: &str) -> bool {
    reply
        .windows(name.len())
        .any(|window| window == name.as_bytes())
}

/// The streams `node` serves to the session of `client`, once it answers.
async fn wait_for_replica_streams(client: &IggyClient, node: usize) -> Bytes {
    let deadline = Instant::now() + PROOF_TIMEOUT;
    loop {
        match client
            .send_binary_request_to_replica(
                GET_STREAMS_CODE,
                first_streams_page(),
                replica_id(node),
            )
            .await
        {
            Ok(reply) => return reply,
            Err(error) => assert!(
                Instant::now() < deadline,
                "node {node} did not serve its streams within {PROOF_TIMEOUT:?}: {error}"
            ),
        }
        sleep(POLL_INTERVAL).await;
    }
}

/// The output in `log` beyond `earlier`, an earlier read of the same node.
/// Captured stdout starts empty at each boot, while a verbose run reads the
/// node's own log, which keeps every boot.
#[expect(
    clippy::option_if_let_else,
    reason = "the `None` arm returns `log` itself, which a `map_or` default cannot take while `strip_prefix` borrows it"
)]
pub(super) fn output_since(log: String, earlier: &str) -> String {
    match log.strip_prefix(earlier) {
        Some(since) => since.to_owned(),
        None => log,
    }
}

/// The first storage incarnation `log` names.
fn logged_incarnation(log: &str) -> Option<String> {
    let (_, rest) = log.split_once(INCARNATION_MARKER)?;
    let (incarnation, _) = rest.split_once('.')?;
    Some(incarnation.to_owned())
}

pub(super) fn copy_directory(source: &Path, destination: &Path) {
    fs::create_dir(destination).expect("create the copy directory");
    for entry in fs::read_dir(source).expect("list the stopped disk") {
        let entry = entry.expect("disk entry");
        let target = destination.join(entry.file_name());
        if entry.file_type().expect("file type").is_dir() {
            copy_directory(&entry.path(), &target);
        } else {
            fs::copy(entry.path(), target).expect("copy a stopped file");
        }
    }
}

async fn wait_until_listening(http: &HttpClient) {
    let deadline = Instant::now() + BOOT_TIMEOUT;
    loop {
        if let Ok(response) = http.client.get(http.url("/ping")).send().await
            && response.status() == StatusCode::OK
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the rebooted voter did not answer HTTP within {BOOT_TIMEOUT:?}"
        );
        sleep(POLL_INTERVAL).await;
    }
}

async fn wait_for_http_status(http: &HttpClient, path: &str, expected: StatusCode) {
    let deadline = Instant::now() + PROOF_TIMEOUT;
    loop {
        let status = http.get(path).await.status();
        if status == expected {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "GET {path} answered {status}, not {expected}, within {PROOF_TIMEOUT:?}"
        );
        sleep(POLL_INTERVAL).await;
    }
}
