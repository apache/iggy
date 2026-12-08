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

use super::crash_recovery_corruption::stderr_is_captured;
use super::register_forwarding::connect_without_login;
use super::storage_verification_gate::output_since;
use crate::server::http_client::{HttpClient, leader_and_follower, node_url};
use iggy::prelude::*;
use iggy_common::login_user::LoginUser;
use integration::harness::TestHarness;
use integration::iggy_harness;
use reqwest::{Response, StatusCode};
use secrecy::SecretString;
use std::fs;
use std::time::Duration;
use tokio::time::{Instant, sleep};

const STORAGE_IDENTITY_FILE: &str = "storage.identity";
pub(super) const READER: &str = "membership-reader";
pub(super) const READER_PASSWORD: &str = "membership-reader-password";
const FORWARDED_HEADER: &str = "iggy-forwarded";
const APPLY_TIMEOUT: Duration = Duration::from_secs(15);
const APPLY_POLL: Duration = Duration::from_millis(50);
const STATIC_NODES: usize = 3;

/// A user with `read_servers` but not `manage_servers` is refused every
/// membership read and change, on binary and HTTP, directly, through a
/// follower relay and with a spoofed forwarded header. The refusals leave no
/// membership record or revision change behind. Root then admits a node, sees it as a learner
/// and finds its operation from a new login.
#[iggy_harness(
    cluster_nodes = 3,
    server(
        sharding.cpu_allocation = "0..1",
        cluster.auth.enabled = true,
        cluster.auth.shared_secret = "membership-admin-test-secret-0123456789abcdef"
    )
)]
async fn given_a_read_servers_user_when_managing_the_cluster_should_be_refused_on_every_path(
    harness: &TestHarness,
) {
    let root = harness.tcp_root_client().await.expect("root client");
    root.create_user(
        READER,
        READER_PASSWORD,
        UserStatus::Active,
        Some(Permissions {
            global: GlobalPermissions {
                read_servers: true,
                manage_streams: true,
                manage_users: true,
                read_streams: true,
                read_users: true,
                ..GlobalPermissions::default()
            },
            streams: None,
        }),
        &UserCreateOptions::default(),
    )
    .await
    .expect("create the reader");
    let before = root
        .get_cluster_members_page(&PageQuery::default())
        .await
        .expect("root reads the members");
    assert_eq!(before.members.items.len(), STATIC_NODES);

    let (leader, follower) = leader_and_follower(harness).await;
    let refused_admission = admission(0, "10.250.0.9");
    for node in [leader, follower] {
        let reader = binary_reader(harness, node).await;
        assert_unauthorized(
            reader
                .get_cluster_members_page(&PageQuery::default())
                .await
                .map(|_| ()),
            "binary members read",
        );
        assert_unauthorized(
            reader
                .get_cluster_operation(ClusterOperationSelector::Active, &PageQuery::default())
                .await
                .map(|_| ()),
            "binary operation read",
        );
        assert_unauthorized(
            reader
                .admit_cluster_node(&refused_admission)
                .await
                .map(|_| ()),
            "binary admission",
        );
    }

    let leader_http = http_reader(harness, leader).await;
    let follower_http = http_reader(harness, follower).await;
    for (http, label) in [(&leader_http, "direct"), (&follower_http, "follower")] {
        for path in [
            "/cluster/members",
            "/cluster/members?consistency=linearizable",
            "/cluster/operations/active",
            "/cluster/operations/active?consistency=linearizable",
        ] {
            assert_status(http.get(path).await, StatusCode::FORBIDDEN, label, path).await;
        }
        let admitted = http
            .client
            .post(http.url("/cluster/members"))
            .bearer_auth(&http.token)
            .json(&refused_admission)
            .send()
            .await
            .expect("admission request");
        assert_status(admitted, StatusCode::FORBIDDEN, label, "/cluster/members").await;
    }
    // The primary ignores the forward marker and authorizes the caller as
    // usual. A follower takes the marker as a hop already made and relays
    // nothing.
    for (http, label, write_status) in [
        (
            &leader_http,
            "spoofed forward to the primary",
            StatusCode::FORBIDDEN,
        ),
        (
            &follower_http,
            "spoofed forward to a follower",
            StatusCode::SERVICE_UNAVAILABLE,
        ),
    ] {
        let read = http
            .client
            .get(http.url("/cluster/members"))
            .bearer_auth(&http.token)
            .header(FORWARDED_HEADER, "1")
            .send()
            .await
            .expect("spoofed read");
        assert_status(read, StatusCode::FORBIDDEN, label, "/cluster/members").await;
        let write = http
            .client
            .post(http.url("/cluster/members"))
            .bearer_auth(&http.token)
            .header(FORWARDED_HEADER, "1")
            .json(&refused_admission)
            .send()
            .await
            .expect("spoofed write");
        assert_status(write, write_status, label, "/cluster/members").await;
    }

    let after = root
        .get_cluster_members_page(&PageQuery::default())
        .await
        .expect("root reads the members");
    assert_eq!(after.revision, before.revision, "a refusal changes nothing");
    assert_eq!(after.members.items.len(), STATIC_NODES);
    assert_eq!(after.active_operation, None);
    assert_not_found(
        root.get_cluster_operation(
            ClusterOperationSelector::Request(refused_admission.request_id),
            &PageQuery::default(),
        )
        .await
        .map(|_| ()),
    );

    let accepted = admission(after.revision, "10.250.0.10");
    let committed = root
        .admit_cluster_node(&accepted)
        .await
        .expect("root admits a node");
    assert!(!committed.existing);
    let members = root
        .get_cluster_members_page(&PageQuery::default())
        .await
        .expect("root reads the members");
    let joining = members
        .members
        .items
        .iter()
        .find(|member| member.node_id == committed.node_id)
        .expect("the admitted node is listed");
    assert_eq!(joining.intent, ClusterMemberIntent::Learner);
    assert_eq!(joining.committed_role, ClusterCommittedRole::None);
    assert_eq!(members.active_operation, Some(committed.operation_id));
    let legacy = root.get_cluster_metadata().await.expect("legacy metadata");
    assert_eq!(
        legacy.nodes.len(),
        STATIC_NODES,
        "the legacy roster never lists the learner"
    );

    let relogged = harness.tcp_root_client().await.expect("a new root login");
    let operation = relogged
        .get_cluster_operation(
            ClusterOperationSelector::Request(accepted.request_id),
            &PageQuery::default(),
        )
        .await
        .expect("the operation of the request");
    assert_eq!(operation.operation_id, committed.operation_id);
    assert_eq!(operation.state, ClusterOperationState::Pending);
    let retried = relogged
        .admit_cluster_node(&accepted)
        .await
        .expect("the same request again");
    assert!(retried.existing);
    assert_eq!(retried.operation_id, committed.operation_id);
    let mismatched = relogged
        .admit_cluster_node(&AdmitClusterNode {
            requested_slot: Some(ClusterNodeId::try_from(20).expect("slot")),
            ..accepted.clone()
        })
        .await
        .expect_err("the same request id with other parameters");
    assert_eq!(
        mismatched.as_code(),
        IggyError::ClusterRequestMismatch.as_code()
    );
}

#[iggy_harness(
    cluster_nodes = 3,
    server(
        sharding.cpu_allocation = "2",
        cluster.coordinator.replica_connections_per_peer = "2",
        cluster.auth.enabled = true,
        cluster.auth.shared_secret = "membership-admin-test-secret-0123456789abcdef"
    )
)]
async fn given_an_admitted_node_when_booting_and_restarting_should_follow_metadata_as_a_learner(
    harness: &mut TestHarness,
) {
    admitted_learner_follows_metadata(harness, false).await;
}

/// A full stop leaves the admission in metadata and the binding on the
/// learner's disk, so every node returns in its role with its config untouched
/// and the learner follows new metadata again.
#[iggy_harness(
    cluster_nodes = 3,
    server(
        sharding.cpu_allocation = "0..1",
        cluster.auth.enabled = true,
        cluster.auth.shared_secret = "membership-admin-test-secret-0123456789abcdef"
    )
)]
async fn given_a_bound_learner_when_the_whole_cluster_restarts_should_follow_metadata_as_a_learner_again(
    harness: &mut TestHarness,
) {
    let BoundLearner {
        root,
        node,
        committed,
        revision,
        disk,
    } = boot_bound_learner(harness).await;
    drop(root);
    let first_boot = harness.node(node).stdout_plain();
    harness
        .node_mut(node)
        .remove_env("IGGY_CLUSTER_JOIN_SECRET");

    harness
        .restart_cluster()
        .await
        .expect("stop every node, then start every node");

    let deadline = Instant::now() + APPLY_TIMEOUT;
    let next = loop {
        if let Ok(root) = harness.tcp_root_client().await
            && let Ok(next) = root
                .admit_cluster_node(&admission(revision, "10.250.0.13"))
                .await
        {
            break next;
        }
        assert!(
            Instant::now() < deadline,
            "the restarted cluster did not commit new metadata"
        );
        sleep(APPLY_POLL).await;
    };
    await_learner_revision(harness, node, next.revision, &first_boot).await;
    let local = harness
        .root_client_for_node(node)
        .await
        .expect("log in through the learner");
    let page = local
        .get_cluster_members_page(&PageQuery::default())
        .await
        .expect("read the learner's membership");
    assert_eq!(page.observation.observer_role, ClusterObserverRole::Learner);
    let learner = page
        .members
        .items
        .iter()
        .find(|member| member.node_id == committed.node_id)
        .expect("learner");
    assert_eq!(learner.committed_role, ClusterCommittedRole::Learner);
    assert_eq!(learner.storage_incarnation, disk);
}

#[iggy_harness(
    cluster_nodes = 3,
    server(
        sharding.cpu_allocation = "0..1",
        cluster.auth.enabled = true,
        cluster.auth.shared_secret = "membership-admin-test-secret-0123456789abcdef",
        cluster.tls.enabled = true,
        cluster.tls.self_signed = true,
        metadata.journal_slots = "256"
    )
)]
async fn given_checkpointed_tls_voters_when_admitting_a_learner_should_transfer_metadata(
    harness: &mut TestHarness,
) {
    let root = harness.tcp_root_client().await.expect("root client");
    for index in 0..220 {
        root.create_stream(&format!("learner-{index}"), &StreamCreateOptions::default())
            .await
            .expect("commit metadata before the learner arrives");
    }
    admitted_learner_follows_metadata(harness, true).await;
}

/// The join record binds the disk the seed accepted. The learner refuses to
/// boot over another node's identity or without one, and boots again once
/// its own identity is back.
#[iggy_harness(
    cluster_nodes = 3,
    server(
        sharding.cpu_allocation = "0..1",
        cluster.auth.enabled = true,
        cluster.auth.shared_secret = "membership-admin-test-secret-0123456789abcdef"
    )
)]
async fn given_a_join_record_on_a_differently_identified_disk_when_the_learner_boots_should_refuse_it(
    harness: &mut TestHarness,
) {
    let learner = boot_bound_learner(harness).await;
    let first_boot = harness.node(learner.node).stdout_plain();
    harness.stop_node(learner.node).expect("stop the learner");
    harness
        .node_mut(learner.node)
        .remove_env("IGGY_CLUSTER_JOIN_SECRET");
    let identity_path = harness
        .node(learner.node)
        .data_path()
        .join(STORAGE_IDENTITY_FILE);
    let own_identity = fs::read(&identity_path).expect("the learner's identity");
    let voter_identity = fs::read(harness.node(0).data_path().join(STORAGE_IDENTITY_FILE))
        .expect("the identity of voter 0");

    fs::write(&identity_path, &voter_identity).expect("put another node's identity in place");
    let refused = harness
        .start_node(learner.node)
        .expect_err("another node's disk cannot boot the join record");
    if stderr_is_captured() {
        assert!(
            refused
                .to_string()
                .contains("belongs to node 0, this node is configured as node 3"),
            "{refused}"
        );
    }
    assert_eq!(fs::read(&identity_path).expect("identity"), voter_identity);

    fs::remove_file(&identity_path).expect("remove the identity");
    let refused = harness
        .start_node(learner.node)
        .expect_err("a disk without its identity cannot boot the join record");
    if stderr_is_captured() {
        let expected = format!(
            "names storage incarnation {}, this node has missing",
            learner.disk
        );
        assert!(refused.to_string().contains(&expected), "{refused}");
    }
    assert!(
        !identity_path.exists(),
        "no identity is minted under a join record"
    );

    fs::write(&identity_path, &own_identity).expect("restore the learner's identity");
    harness
        .start_node(learner.node)
        .expect("the admitted disk boots again");
    await_learner_revision(harness, learner.node, learner.revision, &first_boot).await;
}

async fn admitted_learner_follows_metadata(harness: &mut TestHarness, checkpointed: bool) {
    let BoundLearner {
        root,
        node,
        committed,
        revision,
        disk,
    } = boot_bound_learner(harness).await;
    let second = root
        .admit_cluster_node(&admission(revision, "10.250.0.12"))
        .await
        .expect("commit new metadata");
    await_learner_revision(harness, node, second.revision, "").await;
    if checkpointed {
        assert!(
            harness
                .node(node)
                .stdout_contains("metadata state transfer installed"),
            "the learner must install the snapshot that covers the evicted metadata"
        );
    }
    let first_boot = harness.node(node).stdout_plain();
    harness.stop_node(node).expect("stop the learner");
    harness
        .node_mut(node)
        .remove_env("IGGY_CLUSTER_JOIN_SECRET");
    let cancelled = root
        .cancel_cluster_admission(&CancelClusterAdmission {
            expected_revision: second.revision,
            operation_id: second.operation_id,
            request_id: ClusterRequestId::generate().expect("request id"),
        })
        .await
        .expect("commit while the learner is offline");
    harness.start_node(node).expect("restart the learner");
    await_learner_revision(harness, node, cancelled.revision, &first_boot).await;
    let local = harness
        .root_client_for_node(node)
        .await
        .expect("log in through the learner");
    let page = local
        .get_cluster_members_page(&PageQuery::default())
        .await
        .expect("read the learner's membership revision");
    assert_eq!(page.observation.observer, committed.node_id);
    assert_eq!(page.observation.observer_role, ClusterObserverRole::Learner);
    assert_eq!(page.revision, cancelled.revision);
    let learner = page
        .members
        .items
        .iter()
        .find(|member| member.node_id == committed.node_id)
        .expect("learner");
    assert_eq!(learner.committed_role, ClusterCommittedRole::Learner);
    assert_eq!(learner.storage_incarnation, disk);
}

struct BoundLearner {
    root: IggyClient,
    node: usize,
    committed: ClusterMutation,
    revision: u64,
    disk: StorageIncarnation,
}

/// Admit node 3 through a root client, boot it with its grant and wait until
/// a seed binds its disk.
async fn boot_bound_learner(harness: &mut TestHarness) -> BoundLearner {
    let root = harness.tcp_root_client().await.expect("root client");
    let initial = root
        .get_cluster_members_page(&PageQuery::default())
        .await
        .expect("static members");
    let mut joiner = harness.node(0).joiner(3).expect("reserve joiner ports");
    let address = joiner.join_endpoint().expect("replica endpoint");
    let secret = JoinGrantSecret::generate().expect("join grant");
    let mut request = admission(initial.revision, &address.ip().to_string());
    request.endpoint.replica = address.port();
    request.endpoint.tcp = joiner.tcp_addr().expect("TCP endpoint").port();
    request.endpoint.http = joiner.http_addr().map_or(0, |http| http.port());
    request.grant_verifier = secret.verifier(initial.cluster_id);
    let committed = root
        .admit_cluster_node(&request)
        .await
        .expect("reserve the slot");
    assert_eq!(committed.node_id.get(), 3);
    let seeds = initial
        .members
        .items
        .iter()
        .rev()
        .map(|member| {
            member
                .endpoint
                .replica_endpoint()
                .expect("static replica address")
                .to_string()
        })
        .collect::<Vec<_>>()
        .join(",");
    joiner.add_env("IGGY_CLUSTER_JOIN_ENABLED", "true");
    joiner.add_env("IGGY_CLUSTER_JOIN_SEEDS", format!("[{seeds}]"));
    joiner.add_env(
        "IGGY_CLUSTER_JOIN_OPERATION_ID",
        committed.operation_id.to_string(),
    );
    joiner.add_env("IGGY_CLUSTER_JOIN_SECRET", secret.expose_hex());
    let node = harness.add_node(joiner);
    harness.start_node(node).expect("boot the joiner");
    let deadline = Instant::now() + APPLY_TIMEOUT;
    let (revision, disk) = loop {
        let page = root
            .get_cluster_members_page(&PageQuery::default())
            .await
            .expect("read members");
        if let Some(member) = page.members.items.iter().find(|member| {
            member.node_id == committed.node_id
                && member.committed_role == ClusterCommittedRole::Learner
        }) {
            assert!(member.storage_incarnation.is_bound());
            break (page.revision, member.storage_incarnation);
        }
        assert!(
            Instant::now() < deadline,
            "the seed did not bind the admission"
        );
        sleep(APPLY_POLL).await;
    };
    BoundLearner {
        root,
        node,
        committed,
        revision,
        disk,
    }
}

/// Wait until `node` logs, beyond its `earlier` output, that it applied
/// membership `revision`.
async fn await_learner_revision(harness: &TestHarness, node: usize, revision: u64, earlier: &str) {
    let marker = format!("1 learners at membership revision {revision}.");
    let deadline = Instant::now() + APPLY_TIMEOUT;
    while !output_since(harness.node(node).stdout_plain(), earlier).contains(&marker) {
        assert!(
            Instant::now() < deadline,
            "the learner did not apply membership revision {revision}"
        );
        sleep(APPLY_POLL).await;
    }
}

pub(super) fn admission(expected_revision: u64, ip: &str) -> AdmitClusterNode {
    AdmitClusterNode {
        request_id: ClusterRequestId::generate().expect("request id"),
        expected_revision,
        requested_slot: None,
        endpoint: ClusterNodeEndpoint {
            name: "joiner".to_owned(),
            ip: ip.to_owned(),
            tcp: 8090,
            quic: 0,
            http: 3000,
            websocket: 0,
            replica: 8091,
        },
        rack: None,
        grant_verifier: JoinGrantSecret::generate()
            .expect("join secret")
            .verifier(1),
        expires_at: IggyTimestamp::from(
            IggyTimestamp::now()
                .as_micros()
                .saturating_add(3_600_000_000),
        ),
    }
}

/// The reader on `node`, once the node applied the user.
pub(super) async fn binary_reader(harness: &TestHarness, node: usize) -> TcpClient {
    let client = connect_without_login(harness.node(node).tcp_addr().expect("tcp address")).await;
    let deadline = Instant::now() + APPLY_TIMEOUT;
    while client.login_user(READER, READER_PASSWORD).await.is_err() {
        assert!(
            Instant::now() < deadline,
            "node {node} never applied the reader"
        );
        sleep(APPLY_POLL).await;
    }
    client
}

/// The reader's HTTP session on `node`, once the node applied the user.
pub(super) async fn http_reader(harness: &TestHarness, node: usize) -> HttpClient {
    let root = HttpClient::login_root_no_redirect(node_url(harness, node)).await;
    let deadline = Instant::now() + APPLY_TIMEOUT;
    loop {
        let response = root
            .client
            .post(root.url("/users/login"))
            .json(&LoginUser {
                username: READER.to_owned(),
                password: SecretString::from(READER_PASSWORD),
                version: None,
                context: None,
            })
            .send()
            .await
            .expect("login request");
        if response.status().is_success() {
            return root.login(READER, READER_PASSWORD).await;
        }
        assert!(
            Instant::now() < deadline,
            "node {node} never applied the reader"
        );
        sleep(APPLY_POLL).await;
    }
}

pub(super) fn assert_unauthorized(result: Result<(), IggyError>, label: &str) {
    let error = result.expect_err(label);
    assert_eq!(
        error.as_code(),
        IggyError::Unauthorized.as_code(),
        "{label}: {error}"
    );
}

fn assert_not_found(result: Result<(), IggyError>) {
    let error = result.expect_err("no operation was recorded");
    assert_eq!(
        error.as_code(),
        IggyError::ClusterOperationNotFound.as_code(),
        "{error}"
    );
}

pub(super) async fn assert_status(
    response: Response,
    expected: StatusCode,
    label: &str,
    path: &str,
) {
    let status = response.status();
    let body = response.text().await.unwrap_or_default();
    assert_eq!(status, expected, "{label} {path}: {body}");
}
