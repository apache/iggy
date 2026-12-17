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

use super::common_move::{create_topic, expect_messages, send};
use super::crash_recovery_corruption::stderr_is_captured;
#[cfg(target_os = "linux")]
use super::metadata_membership::refused_boot;
use super::metadata_membership::{await_voters, create_stream, logged_in, promote, remove_voter};
use super::register_forwarding::connect_without_login;
use super::release_activation::await_registered_disks;
#[cfg(target_os = "linux")]
use super::release_compatibility::{ServerBuild, assert_stopped_cleanly};
use crate::server::http_client::{HttpClient, leader_and_follower, node_url};
use iggy::prelude::*;
#[cfg(target_os = "linux")]
use iggy_binary_protocol::Operation;
use iggy_common::login_user::LoginUser;
use integration::harness::TestHarness;
use integration::iggy_harness;
#[cfg(target_os = "linux")]
use journal::prepare_journal::find_prepare_header;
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
    // Each static node's first disk report advances the membership revision.
    let before = await_registered_disks(harness, &root).await;
    assert_eq!(before.members.items.len(), STATIC_NODES);

    let (leader, follower) = leader_and_follower(harness).await;
    let refused_admission = admission(0, "10.250.0.9");
    let refused_activation = ActivateRelease {
        request_id: ClusterRequestId::generate().expect("activation request id"),
        expected_revision: before.revision,
        source_level: 1,
        target_level: 2,
    };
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
        assert_unauthorized(
            reader
                .activate_release(&refused_activation)
                .await
                .map(|_| ()),
            "binary activation",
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
        let activated = http
            .client
            .post(http.url("/cluster/activations"))
            .bearer_auth(&http.token)
            .json(&refused_activation)
            .send()
            .await
            .expect("activation request");
        assert_status(
            activated,
            StatusCode::FORBIDDEN,
            label,
            "/cluster/activations",
        )
        .await;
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
        let activate = http
            .client
            .post(http.url("/cluster/activations"))
            .bearer_auth(&http.token)
            .header(FORWARDED_HEADER, "1")
            .json(&refused_activation)
            .send()
            .await
            .expect("spoofed activation");
        assert_status(activate, write_status, label, "/cluster/activations").await;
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

    let accepted = admission(after.revision, "joiner.example.invalid");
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
    assert_eq!(joining.endpoint.ip, accepted.endpoint.ip);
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

#[iggy_harness(
    cluster_nodes = 1,
    server(
        cluster.enabled = true,
        sharding.cpu_allocation = "2",
        cluster.coordinator.replica_connections_per_peer = "2",
        cluster.auth.enabled = true,
        cluster.auth.shared_secret = "membership-admin-test-secret-0123456789abcdef"
    )
)]
async fn given_one_voter_when_promoting_a_learner_should_recover_the_last_acknowledged_create(
    harness: &mut TestHarness,
) {
    let learner = boot_bound_learner(harness).await;
    let page = await_learner_revision(harness, learner.node, learner.revision).await;
    assert_eq!(page.observation.observer, learner.committed.node_id);
    harness
        .node_mut(learner.node)
        .remove_env("IGGY_CLUSTER_JOIN_SECRET");
    drop(learner);
    let primary = logged_in(harness, 0).await;
    let (stream_id, topic_id) = persist_message(&primary).await;
    promote(&primary, &[1], 0).await;
    let voters = [0, 1];
    await_voters(&primary, &voters).await;
    let name = "last-before-restart";
    create_stream(&primary, name).await;
    drop(primary);
    harness
        .restart_cluster()
        .await
        .expect("restart both voters");

    let stream = Identifier::named(name).expect("stream name");
    for voter in voters {
        let client = logged_in(harness, usize::from(voter)).await;
        await_voters(&client, &voters).await;
        assert!(
            client
                .get_stream(&stream)
                .await
                .expect("read recovered metadata")
                .is_some(),
            "voter {voter} lost the last acknowledged create"
        );
        if voter == 0 {
            expect_messages(&client, &stream_id, &topic_id, 0, 1).await;
        }
    }
}

#[iggy_harness(
    cluster_nodes = 2,
    server(
        sharding.cpu_allocation = "0..1",
        cluster.auth.enabled = true,
        cluster.auth.shared_secret = "membership-admin-test-secret-0123456789abcdef"
    )
)]
async fn given_two_voters_when_shrinking_to_one_should_serve_persisted_messages_after_restart(
    harness: &mut TestHarness,
) {
    let client = logged_in(harness, 0).await;
    remove_voter(&client, 1, 0).await;
    await_voters(&client, &[0]).await;
    let (stream, topic) = persist_message(&client).await;
    drop(client);
    harness.stop_node(1).expect("stop removed voter");
    harness.stop_node(0).expect("stop remaining voter");
    // A crash between writing the cut and proving the previous group's
    // storage can leave its pending marker on the only surviving disk.
    let data_path = harness.node(0).data_path().clone();
    let mut marker = super::STORAGE_REVISION_MAGIC.to_vec();
    marker.extend_from_slice(&super::STORAGE_REVISION_PENDING.to_le_bytes());
    marker.extend_from_slice(&iggy_common::calculate_checksum(&marker).to_le_bytes());
    fs::write(data_path.join(super::STORAGE_REVISION_FILE), marker).expect("pending revision");
    harness.start_node(0).expect("restart remaining voter");
    let client = logged_in(harness, 0).await;
    await_voters(&client, &[0]).await;
    assert!(
        super::storage_revision(&data_path).is_some_and(|op| op != super::STORAGE_REVISION_PENDING)
    );
    expect_messages(&client, &stream, &topic, 0, 1).await;
}

async fn persist_message(client: &TcpClient) -> (Identifier, Identifier) {
    let (stream, topic) = create_topic(
        client,
        "membership-restart",
        "messages",
        &TopicCreateOptions {
            partitions_count: Some(1),
            replication_factor: Some(1),
            durability: Durability::Persisted,
            ..TopicCreateOptions::default()
        },
    )
    .await;
    let stream = Identifier::numeric(stream).expect("stream id");
    let topic = Identifier::numeric(topic).expect("topic id");
    send(client, &stream, &topic, 0, 0..1).await;
    expect_messages(client, &stream, &topic, 0, 1).await;
    (stream, topic)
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
    let page = await_learner_revision(harness, node, next.revision).await;
    assert_eq!(page.active_operation, Some(next.operation_id));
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
    await_learner_revision(harness, learner.node, learner.revision).await;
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
    await_learner_revision(harness, node, second.revision).await;
    if checkpointed {
        assert!(
            harness
                .node(node)
                .stdout_contains("metadata state transfer installed"),
            "the learner must install the snapshot that covers the evicted metadata"
        );
    }
    harness.stop_node(node).expect("stop the learner");
    harness
        .node_mut(node)
        .remove_env("IGGY_CLUSTER_JOIN_SECRET");
    let cancelled = root
        .cancel_cluster_operation(&CancelClusterOperation {
            expected_revision: second.revision,
            operation_id: second.operation_id,
            request_id: ClusterRequestId::generate().expect("request id"),
        })
        .await
        .expect("commit while the learner is offline");
    harness.start_node(node).expect("restart the learner");
    let page = await_learner_revision(harness, node, cancelled.revision).await;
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

/// Admit the next free slot through a root client, boot it with its grant and wait until
/// a seed binds its disk.
async fn boot_bound_learner(harness: &mut TestHarness) -> BoundLearner {
    let root = harness.tcp_root_client().await.expect("root client");
    let initial = root
        .get_cluster_members_page(&PageQuery::default())
        .await
        .expect("static members");
    let slot = u8::try_from(harness.cluster_size()).expect("cluster fits replica slots");
    let mut joiner = harness.node(0).joiner(slot).expect("reserve joiner ports");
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
    assert_eq!(committed.node_id.get(), slot);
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

async fn await_learner_revision(
    harness: &TestHarness,
    node: usize,
    revision: u64,
) -> ClusterMembers {
    let deadline = Instant::now() + APPLY_TIMEOUT;
    let local = harness
        .root_client_for_node(node)
        .await
        .expect("log in through the learner");
    loop {
        if let Ok(page) = local.get_cluster_members_page(&PageQuery::default()).await
            && page.observation.observer_role == ClusterObserverRole::Learner
            && usize::from(page.observation.observer.get()) == node
            && page.revision >= revision
        {
            return page;
        }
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

#[cfg(target_os = "linux")]
#[tokio::test]
#[serial_test::parallel]
#[ignore = "requires two historical server builds and the old server launcher"]
async fn audit_bound_learner_across_release_restart() {
    restart_bound_learner_across_release(false).await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[serial_test::parallel]
#[ignore = "requires two historical server builds and the old server launcher"]
async fn given_a_checkpointed_learner_binding_when_restarting_on_another_build_should_keep_the_same_disk()
 {
    restart_bound_learner_across_release(true).await;
}

#[cfg(target_os = "linux")]
async fn restart_bound_learner_across_release(checkpointed: bool) {
    let old_build = ServerBuild::from_env("OLD");
    let new_build = ServerBuild::from_env("NEW");
    old_build.assert_distinct(&new_build);
    let launcher = std::env::var("CARGO_BIN_EXE_iggy-server").expect("old server launcher");
    assert!(std::path::Path::new(&launcher).is_absolute());
    let mut harness = learner_release_harness(Some(launcher));
    harness.start().await.expect("start the historical voters");
    let BoundLearner {
        root,
        node,
        committed,
        revision,
        disk,
    } = boot_bound_learner(&mut harness).await;

    let records = [
        (committed.operation_id, Operation::ManageClusterResolved),
        (revision, Operation::BindClusterNode),
    ];
    prepare_learner_restart(&harness, &root, &records, checkpointed).await;
    drop(root);
    harness
        .node_mut(node)
        .remove_env("IGGY_CLUSTER_JOIN_SECRET");

    assert_eq!(harness.cluster_size(), 4);
    for (slot, server) in harness.all_servers().iter().enumerate() {
        old_build.assert_running(server, slot);
    }
    harness
        .stop_all_at_once()
        .await
        .expect("stop every old process");
    for server in &harness.all_servers()[..STATIC_NODES] {
        let metadata = server.data_path().join("metadata");
        assert_eq!(
            metadata.join("snapshot.bin").is_file(),
            checkpointed,
            "the admission fixture must have its selected recovery source"
        );
        for (op, expected) in records {
            let durable = find_prepare_header(&metadata.join("journal.wal"), op)
                .expect("inspect stopped source journal")
                .header;
            assert_eq!(
                durable.map(|header| header.operation),
                (!checkpointed).then_some(expected)
            );
        }
    }
    for slot in 0..harness.cluster_size() {
        assert_stopped_cleanly(harness.node(slot));
        new_build.select(harness.node_mut(slot));
    }
    for slot in 0..harness.cluster_size() {
        harness
            .start_node(slot)
            .expect("restart on the destination build");
        new_build.assert_running(harness.node(slot), slot);
    }

    let (root, mut current) = read_reopened_membership(&harness).await;
    let deadline = Instant::now() + APPLY_TIMEOUT;
    let next = loop {
        match root
            .admit_cluster_node(&admission(current.revision, "10.250.0.13"))
            .await
        {
            Ok(next) => break next,
            Err(IggyError::ClusterRevisionChanged) if Instant::now() < deadline => {
                current = root
                    .get_cluster_members_page(&PageQuery::default())
                    .await
                    .expect("read the new revision");
            }
            Err(error) => panic!("the restarted cluster refused the new admission: {error}"),
        }
    };
    let page = await_learner_revision(&harness, node, next.revision).await;
    assert_eq!(page.active_operation, Some(next.operation_id));
    let learner = page
        .members
        .items
        .iter()
        .find(|member| member.node_id == committed.node_id)
        .expect("learner");
    assert_eq!(learner.committed_role, ClusterCommittedRole::Learner);
    assert_eq!(learner.storage_incarnation, disk);
    println!(
        "voters and learner reopened, and the same learner disk applied new metadata without the join secret"
    );
}

#[cfg(target_os = "linux")]
async fn prepare_learner_restart(
    harness: &TestHarness,
    root: &IggyClient,
    records: &[(u64, Operation)],
    checkpointed: bool,
) {
    let deadline = Instant::now() + APPLY_TIMEOUT;
    loop {
        let all_copies = harness.all_servers()[..STATIC_NODES].iter().all(|server| {
            let wal = server.data_path().join("metadata/journal.wal");
            records.iter().all(|(op, expected)| {
                find_prepare_header(&wal, *op)
                    .expect("inspect source journal")
                    .header
                    .is_some_and(|header| header.operation == *expected)
            })
        });
        if all_copies {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "all voter WALs must contain the admission and binding"
        );
        sleep(APPLY_POLL).await;
    }
    if checkpointed {
        for index in 0..140 {
            root.create_stream(
                &format!("learner-checkpoint-{index}"),
                &StreamCreateOptions::default(),
            )
            .await
            .expect("fill the journal past its checkpoint boundary");
        }
        let deadline = Instant::now() + APPLY_TIMEOUT;
        while !harness.all_servers()[..STATIC_NODES]
            .iter()
            .all(|server| server.stdout_contains("forced checkpoint completed"))
        {
            assert!(
                Instant::now() < deadline,
                "all three voters must checkpoint"
            );
            sleep(APPLY_POLL).await;
        }
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[serial_test::parallel]
#[ignore = "requires pinned source and destination builds"]
async fn given_cancelled_and_expired_grants_when_restarting_on_another_build_should_refuse_both_joiners()
 {
    let source = ServerBuild::from_env("OLD");
    let destination = ServerBuild::from_env("NEW");
    source.assert_distinct(&destination);
    let mut harness = learner_release_harness(None);
    for slot in 0..STATIC_NODES {
        source.select(harness.node_mut(slot));
    }
    harness.start().await.expect("start historical voters");
    for (slot, voter) in harness.all_servers().iter().enumerate() {
        source.assert_running(voter, slot);
    }
    let root = harness.tcp_root_client().await.expect("root client");
    let mut grants = Vec::new();
    for (slot, expected) in [
        (3, ClusterOperationState::Cancelled),
        (4, ClusterOperationState::Expired),
    ] {
        let current = root
            .get_cluster_members_page(&PageQuery::default())
            .await
            .expect("formed source roster");
        let mut joiner = harness
            .node(0)
            .joiner(slot)
            .expect("reserve joiner endpoints");
        let endpoint = joiner.join_endpoint().expect("replica endpoint");
        let secret = JoinGrantSecret::generate().expect("generate grant");
        let mut request = admission(current.revision, &endpoint.ip().to_string());
        request.requested_slot = Some(ClusterNodeId::try_from(slot).expect("slot"));
        request.endpoint.name = format!("candidate-{slot}");
        request.endpoint.replica = endpoint.port();
        request.endpoint.tcp = joiner.tcp_addr().expect("TCP endpoint").port();
        request.endpoint.http = joiner.http_addr().expect("HTTP endpoint").port();
        request.grant_verifier = secret.verifier(current.cluster_id);
        if expected == ClusterOperationState::Expired {
            request.expires_at = IggyTimestamp::from(IggyTimestamp::now().as_micros() + 3_000_000);
        }
        let committed = root
            .admit_cluster_node(&request)
            .await
            .expect("admit the joiner");
        assert_eq!(committed.node_id.get(), slot);
        if expected == ClusterOperationState::Cancelled {
            root.cancel_cluster_operation(&CancelClusterOperation {
                expected_revision: committed.revision,
                operation_id: committed.operation_id,
                request_id: ClusterRequestId::generate().expect("cancellation id"),
            })
            .await
            .expect("revoke the grant before stopping");
        }

        let seeds = current
            .members
            .items
            .iter()
            .filter(|member| member.committed_role == ClusterCommittedRole::Voter)
            .map(|member| {
                member
                    .endpoint
                    .replica_endpoint()
                    .expect("seed replica endpoint")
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
        destination.select(&mut joiner);
        let node = harness.add_node(joiner);
        grants.push((node, committed, request.expires_at, expected));
    }
    drop(root);
    harness.stop_all_at_once().await.expect("stop every voter");
    for slot in 0..STATIC_NODES {
        assert_stopped_cleanly(harness.node(slot));
        destination.select(harness.node_mut(slot));
    }
    for slot in 0..STATIC_NODES {
        harness.start_node(slot).expect("reopen the voters");
        destination.assert_running(harness.node(slot), slot);
    }
    let (root, _) = read_reopened_membership(&harness).await;
    for (node, grant, expires_at, expected) in grants {
        if expected == ClusterOperationState::Expired {
            let deadline = Instant::now() + APPLY_TIMEOUT;
            while IggyTimestamp::now().as_micros() <= expires_at.as_micros() {
                assert!(Instant::now() < deadline, "grant never reached its expiry");
                sleep(APPLY_POLL).await;
            }
        }
        let operation = root
            .get_cluster_operation(
                ClusterOperationSelector::Operation(grant.operation_id),
                &PageQuery::default(),
            )
            .await
            .expect("read the recovered admission operation");
        assert_eq!(operation.state, expected);
        assert!(!operation.bound_incarnation.is_bound());
        let refusal = refused_boot(&mut harness, node);
        assert!(
            refusal.contains(&format!(
                "refused admission operation {}: {expected}",
                grant.operation_id
            )),
            "unexpected join refusal: {refusal}"
        );
        assert!(!harness.node(node).data_path().join("join.record").exists());
    }
}

#[cfg(target_os = "linux")]
fn learner_release_harness(launcher: Option<String>) -> TestHarness {
    let settings = std::collections::HashMap::from([
        ("IGGY_SHARDING_CPU_ALLOCATION".to_owned(), "0..1".to_owned()),
        ("IGGY_METADATA_JOURNAL_SLOTS".to_owned(), "256".to_owned()),
        ("IGGY_CLUSTER_AUTH_ENABLED".to_owned(), "true".to_owned()),
        (
            "IGGY_CLUSTER_AUTH_SHARED_SECRET".to_owned(),
            "membership-admin-test-secret-0123456789abcdef".to_owned(),
        ),
    ]);
    TestHarness::builder()
        .cluster_nodes(STATIC_NODES)
        .server(
            integration::harness::TestServerConfig::builder()
                .extra_envs(settings)
                .maybe_executable_path(launcher)
                .build(),
        )
        .build()
        .expect("release restart harness")
}

#[cfg(target_os = "linux")]
async fn read_reopened_membership(harness: &TestHarness) -> (IggyClient, ClusterMembers) {
    let deadline = Instant::now() + APPLY_TIMEOUT;
    loop {
        if let Ok(root) = harness.tcp_root_client().await
            && let Ok(current) = root.get_cluster_members_page(&PageQuery::default()).await
        {
            return (root, current);
        }
        assert!(
            Instant::now() < deadline,
            "the restarted cluster did not serve membership"
        );
        sleep(APPLY_POLL).await;
    }
}
