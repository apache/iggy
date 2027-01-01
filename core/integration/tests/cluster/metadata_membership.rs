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

use super::common_move::{admitted, create_topic, expect_messages, movement, send};
use super::crash_recovery_corruption::stderr_is_captured;
use super::membership_admin::admission;
use super::placement_operations::{ClusterAction, holders_of, run};
use super::register_forwarding::connect_without_login;
#[cfg(target_os = "linux")]
use super::release_compatibility::{ServerBuild, assert_stopped_cleanly};
use super::storage_verification_gate::output_since;
use crate::server::http_client::{HttpClient, node_url};
use aws_lc_rs::digest::{SHA256, digest};
use iggy::prelude::*;
use iggy_binary_protocol::namespace::METADATA_GROUP;
#[cfg(target_os = "linux")]
use integration::harness::TestServerConfig;
use integration::harness::{ServerHandle, TestBinaryError, TestHarness, cargo_bin_path};
use integration::iggy_harness;
use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair};
use std::collections::{BTreeSet, HashMap};
use std::fs;
use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;
use tokio::time::{Instant, sleep};

const BUDGET: Duration = Duration::from_secs(60);
const POLL: Duration = Duration::from_millis(100);
/// How long a move toward a learner is watched for a cut that must not come.
const LEARNER_HOLD: Duration = Duration::from_secs(5);
const STATIC_NODES: [u8; 3] = [0, 1, 2];
const GROWN_NODES: [u8; 5] = [0, 1, 2, 3, 4];
const STREAM_NAME: &str = "metadata-membership-stream";
const TOPIC_NAME: &str = "metadata-membership-topic";
const JOIN_SECRET_ENV: &str = "IGGY_CLUSTER_JOIN_SECRET";
const ROSTER_KEYS: [&str; 8] = [
    "NAME",
    "IP",
    "REPLICA_ID",
    "PORTS_TCP",
    "PORTS_TCP_REPLICA",
    "PORTS_HTTP",
    "PORTS_QUIC",
    "PORTS_WEBSOCKET",
];
/// With `metadata.journal_slots = 256`, a node starts a checkpoint once its
/// commit is this many ops past its last one.
const CHECKPOINT_EVERY: u64 = 128;
const CHECKPOINT_MARKER: &str = "forced checkpoint completed";
/// A restarted voter rejoins once every other voter answered its probe.
pub(super) const RECOVERY_BOUND: &str =
    "Every other voter answered the recovery probe of this boot";

#[iggy_harness(
    cluster_nodes = 3,
    manual_start,
    server(
        sharding.cpu_allocation = "0..1",
        cluster.auth.enabled = true,
        cluster.auth.shared_secret = "metadata-membership-test-secret-0123456789abcdef"
    )
)]
async fn given_dns_only_certificates_when_a_replica_joins_should_promote_and_recover_by_name(
    harness: &mut TestHarness,
) {
    let directory = harness.test_dir().to_owned();
    use_dns_roster(harness);
    configure_pinned_voters(harness, &directory, &["localhost"]);
    harness.start().await.expect("start DNS voters");
    let primary = metadata_primary(harness, &STATIC_NODES).await;
    let client = logged_in(harness, usize::from(primary)).await;
    bind_with(harness, &client, 3, |joiner| {
        set_replica_key(joiner, &directory, 3);
        use_dns_endpoint(joiner);
    })
    .await;
    promote(&client, &[3], primary).await;
    let voters = [0, 1, 2, 3];
    await_voters(&client, &voters).await;
    create_stream(&client, "before-dns-restart").await;
    drop(client);
    harness.stop_node(3).expect("stop the promoted voter");
    let server = cargo_bin_path("iggy-server").unwrap();
    let preflight = harness
        .node(3)
        .storage_preflight(&server, 3, &HashMap::new())
        .unwrap();
    assert!(preflight.status.success(), "{preflight:?}");
    harness.start_node(3).expect("restore the DNS voter");
    harness
        .restart_cluster()
        .await
        .expect("recover the promoted node without its grant");
    let recovered = logged_in(harness, 3).await;
    await_voters(&recovered, &voters).await;
    let roster = recovered
        .get_cluster_metadata()
        .await
        .expect("read voter metadata");
    assert_eq!(roster.nodes.len(), voters.len());
    assert!(
        roster.nodes.iter().all(|node| node.ip == "localhost"),
        "{roster:?}"
    );
    let leader = metadata_primary(harness, &voters).await;
    create_stream(
        &logged_in(harness, usize::from(leader)).await,
        "after-dns-restart",
    )
    .await;
}

#[iggy_harness(
    cluster_nodes = 3,
    server(
        sharding.cpu_allocation = "0..1",
        cluster.auth.enabled = true,
        cluster.auth.shared_secret = "metadata-membership-test-secret-0123456789abcdef"
    )
)]
async fn given_three_voters_when_promoting_two_learners_should_vote_through_stale_rosters_and_shrink_back(
    harness: &mut TestHarness,
) {
    let clients = static_clients(harness).await;
    let client = &clients[0];
    let options = TopicCreateOptions {
        partitions_count: Some(2),
        replication_factor: Some(3),
        durability: Durability::Persisted,
        ..TopicCreateOptions::default()
    };
    let (stream_id, topic_id) = create_topic(client, STREAM_NAME, TOPIC_NAME, &options).await;
    bind_with(harness, client, 3, use_dns_endpoint).await;
    bind_learner(harness, client, 4).await;

    let moved = move_partition(client, stream_id, topic_id, &[0, 1, 3]).await;
    let hold = Instant::now() + LEARNER_HOLD;
    while Instant::now() < hold {
        let operation = read_operation(client, moved.operation_id).await;
        assert!(
            operation
                .groups
                .items
                .iter()
                .filter_map(|group| group.movement.as_ref())
                .all(|movement| matches!(
                    movement.phase,
                    ClusterGroupMovePhase::Planned | ClusterGroupMovePhase::Staging
                )),
            "a learner target let the move cut: {operation:?}"
        );
        sleep(POLL).await;
    }

    let primary = metadata_primary(harness, &STATIC_NODES).await;
    promote(client, &[3, 4], primary).await;
    await_voters(client, &GROWN_NODES).await;
    await_completed(client, moved.operation_id).await;
    let stream = Identifier::numeric(stream_id).expect("stream id");
    let topic = Identifier::numeric(topic_id).expect("topic id");
    client
        .create_partitions(&stream, &topic, 1)
        .await
        .expect("extend the topic after growth");
    drop(clients);

    let earlier = outputs(harness, GROWN_NODES.len());
    harness
        .restart_cluster()
        .await
        .expect("restart every node on the original roster");
    for node in GROWN_NODES {
        await_output(
            harness,
            node,
            &earlier[usize::from(node)],
            "the configured cluster roster omits metadata voters [3, 4], which keep their vote",
        )
        .await;
        await_output(harness, node, &earlier[usize::from(node)], RECOVERY_BOUND).await;
    }
    let recovered = logged_in(harness, 0).await;
    create_stream(&recovered, "committed-after-all-five-restarted").await;
    let directories = format!("streams/{stream_id}/topics/{topic_id}/partitions");
    assert_eq!(
        holders_of(harness, &format!("{directories}/1")),
        BTreeSet::from(STATIC_NODES)
    );
    assert_eq!(
        holders_of(harness, &format!("{directories}/2")).len(),
        STATIC_NODES.len()
    );
    recovered
        .delete_partitions(&stream, &topic, 1)
        .await
        .expect("release the extension");
    drop(recovered);
    // Nodes 3 and 4 must vote for a commit without nodes 1 and 2.
    for node in [1, 2] {
        harness.stop_node(node).expect("stop a static voter");
    }
    let survivor = logged_in(harness, 0).await;
    create_stream(&survivor, "committed-by-the-grown-voters").await;
    await_voters(&survivor, &GROWN_NODES).await;
    // Epoch-zero partitions sit on the roster the cluster formed with.
    let grown = endpoints(harness, &[3, 4]).await;
    for (index, endpoint) in (STATIC_NODES.len()..).zip(&grown) {
        for (key, value) in roster_entry(endpoint) {
            harness
                .node_mut(2)
                .add_env(format!("IGGY_CLUSTER_NODES_{index}_{key}"), value);
        }
    }
    let earlier = outputs(harness, STATIC_NODES.len());
    for node in [1, 2] {
        harness.start_node(node).expect("restart a voter");
    }
    let expanded = logged_in(harness, 2).await;
    await_voters(&expanded, &GROWN_NODES).await;
    assert_eq!(
        holders_of(harness, &format!("{directories}/1")),
        BTreeSet::from(STATIC_NODES)
    );
    for index in STATIC_NODES.len()..GROWN_NODES.len() {
        remove_roster_entry(harness.node_mut(2), index);
    }
    drop(survivor);
    for node in [1, 2] {
        await_output(harness, node, &earlier[usize::from(node)], RECOVERY_BOUND).await;
    }
    for node in [2, 3] {
        harness.stop_node(node).expect("stop a node");
    }
    let survivor = logged_in(harness, 0).await;
    let before = survivor
        .get_cluster_members_page(&PageQuery::default())
        .await
        .expect("read members");
    let refused = survivor
        .remove_metadata_voter(&RemoveMetadataVoter {
            request_id: ClusterRequestId::generate().expect("request id"),
            expected_revision: before.revision,
            node: node_id(4),
            primary_node: node_id(0),
        })
        .await;
    assert!(
        matches!(refused, Err(IggyError::ClusterMetadataQuorumUnavailable)),
        "two of four cannot elect: {refused:?}"
    );
    await_voters(&survivor, &GROWN_NODES).await;
    let previous = outputs(harness, GROWN_NODES.len());
    start_nodes(harness, &[2, 3]);
    for node in [2, 3] {
        await_output(harness, node, &previous[usize::from(node)], RECOVERY_BOUND).await;
    }
    harness
        .stop_node(3)
        .expect("retain the minimum viable target quorum");
    harness.node_mut(4).expect_exit();
    let earlier = harness.node(0).stdout_plain();
    remove_voter(&survivor, 4, 0).await;
    await_output(harness, 0, &earlier, "at Cut {").await;
    drop(survivor);
    harness
        .kill_node(0)
        .expect("crash node 0 before the confirmation");
    for node in [0, 3] {
        harness.start_node(node).expect("start a node");
    }
    let survivor = logged_in(harness, 1).await;
    await_voters(&survivor, &[0, 1, 2, 3]).await;
    let revision = survivor
        .get_cluster_members_page(&PageQuery::default())
        .await
        .expect("read the members")
        .revision;
    let kept = survivor
        .remove_metadata_voter(&RemoveMetadataVoter {
            request_id: ClusterRequestId::generate().expect("request id"),
            expected_revision: revision,
            node: node_id(3),
            primary_node: node_id(0),
        })
        .await;
    assert!(
        matches!(kept, Err(IggyError::ClusterNodeHoldsCopies)),
        "node 3 stores the moved copy: {kept:?}"
    );
    let returned = move_partition(&survivor, stream_id, topic_id, &STATIC_NODES).await;
    await_completed(&survivor, returned.operation_id).await;
    let earlier = harness.node(3).stdout_plain();
    harness.node_mut(3).expect_exit();
    remove_voter(&survivor, 3, 0).await;
    await_voters(&survivor, &STATIC_NODES).await;
    await_output(harness, 3, &earlier, "at Cut {").await;
    drop(survivor);
    // Two of three voters commit, which two of five could not.
    for node in [2, 3, 4] {
        harness.stop_node(node).expect("stop a node");
    }
    let refusal = refused_boot(harness, 3);
    if stderr_is_captured() {
        assert!(
            refusal.contains("node 3 left the metadata group"),
            "{refusal}"
        );
    }
    let pair = logged_in(harness, 0).await;
    create_stream(&pair, "committed-by-two-of-three").await;
    drop(pair);

    let endpoints = endpoints(harness, &STATIC_NODES).await;
    for node in [0, 1] {
        harness.stop_node(node).expect("stop a static voter");
    }
    let earlier = outputs(harness, STATIC_NODES.len());
    for node in STATIC_NODES {
        let server = harness.node_mut(usize::from(node));
        for (index, endpoint) in endpoints.iter().rev().enumerate() {
            for (key, value) in roster_entry(endpoint) {
                server.add_env(format!("IGGY_CLUSTER_NODES_{index}_{key}"), value);
            }
        }
    }
    let empty = harness.test_dir().join("empty-roster.toml");
    fs::write(&empty, "[cluster]\nnodes = []\n").expect("write the empty discovery roster");
    let server = harness.node_mut(0);
    server.add_env("IGGY_CONFIG_PATH", empty.to_string_lossy());
    for index in 0..STATIC_NODES.len() {
        remove_roster_entry(server, index);
    }
    for node in STATIC_NODES {
        harness
            .start_node(usize::from(node))
            .expect("start on the reordered roster");
    }
    for node in STATIC_NODES {
        await_output(
            harness,
            node,
            &earlier[usize::from(node)],
            if node == 0 { "the configured cluster roster lists no node" } else { "the configured cluster roster lists [2, 1, 0], the durable metadata voters are [0, 1, 2] in that order" },
        )
        .await;
    }
    let reordered = logged_in(harness, 0).await;
    create_stream(&reordered, "committed-on-a-reordered-roster").await;
    await_voters(&reordered, &STATIC_NODES).await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
#[serial_test::parallel]
#[ignore = "requires pinned source and destination builds"]
async fn given_a_removed_voter_disk_when_returning_after_a_release_restart_should_be_refused() {
    let source = ServerBuild::from_env("OLD");
    let destination = ServerBuild::from_env("NEW");
    let settings = std::collections::HashMap::from([
        ("IGGY_SHARDING_CPU_ALLOCATION".to_owned(), "2".to_owned()),
        ("IGGY_CLUSTER_AUTH_ENABLED".to_owned(), "true".to_owned()),
        (
            "IGGY_CLUSTER_AUTH_SHARED_SECRET".to_owned(),
            "metadata-membership-test-secret-0123456789abcdef".to_owned(),
        ),
    ]);
    let mut harness = TestHarness::builder()
        .cluster_nodes(STATIC_NODES.len())
        .server(TestServerConfig::builder().extra_envs(settings).build())
        .build()
        .expect("release restart harness");
    for slot in 0..STATIC_NODES.len() {
        source.select(harness.node_mut(slot));
    }
    harness.start().await.expect("start historical voters");
    let client = logged_in(&harness, 0).await;
    bind_with(&mut harness, &client, 3, |joiner| source.select(joiner)).await;
    for (slot, node) in harness.all_servers().iter().enumerate() {
        source.assert_running(node, slot);
    }
    promote(&client, &[3], 0).await;
    await_voters(&client, &[0, 1, 2, 3]).await;
    create_stream(&client, "before-retiring-the-voter").await;
    let before = harness.node(3).stdout_plain();
    remove_voter(&client, 3, 0).await;
    await_voters(&client, &STATIC_NODES).await;
    await_output(&harness, 3, &before, "at Cut {").await;
    drop(client);

    harness
        .stop_all_at_once()
        .await
        .expect("stop the historical cluster");
    let identity = harness.node(3).data_path().join("storage.identity");
    let retired_disk = fs::read(&identity).expect("the stopped disk identity");
    for slot in 0..harness.cluster_size() {
        assert_stopped_cleanly(harness.node(slot));
        destination.select(harness.node_mut(slot));
    }
    for slot in 0..STATIC_NODES.len() {
        harness.start_node(slot).expect("reopen a surviving voter");
        destination.assert_running(harness.node(slot), slot);
    }
    let client = logged_in(&harness, 0).await;
    await_voters(&client, &STATIC_NODES).await;
    let refusal = refused_boot(&mut harness, 3);
    assert!(
        refusal.contains("node 3 left the metadata group"),
        "{refusal}"
    );
    assert_eq!(
        fs::read(&identity).expect("the retired disk identity"),
        retired_disk
    );
    create_stream(&client, "after-refusing-the-retired-voter").await;
    assert!(
        client
            .get_stream(&Identifier::named("before-retiring-the-voter").expect("stream name"))
            .await
            .expect("read recovered metadata")
            .is_some()
    );
    await_voters(&client, &STATIC_NODES).await;
}

#[iggy_harness(
    cluster_nodes = 3,
    manual_start,
    server(
        sharding.cpu_allocation = "0..1",
        cluster.auth.enabled = true,
        cluster.auth.shared_secret = "metadata-membership-test-secret-0123456789abcdef",
        metadata.journal_slots = "256"
    )
)]
async fn given_an_entered_voter_when_restarting_from_each_disk_shape_should_vote_again(
    harness: &mut TestHarness,
) {
    let directory = harness.test_dir().to_owned();
    for slot in STATIC_NODES {
        let node = harness.node_mut(usize::from(slot));
        node.remove_env("IGGY_CLUSTER_NODES_0_IP");
        node.add_env("IGGY_CLUSTER_NODES_0_HOSTNAME", "localhost");
    }
    configure_pinned_voters(harness, &directory, &["127.0.0.1", "localhost"]);
    harness.start().await.expect("start the pinned voters");
    let original = endpoints(harness, &[0]).await[0].replica_target().unwrap();
    let clients = static_clients(harness).await;
    for slot in [3, 4] {
        bind_with(harness, &clients[0], slot, |joiner| {
            set_replica_key(joiner, &directory, slot);
        })
        .await;
    }
    let primary = metadata_primary(harness, &STATIC_NODES).await;
    let writer = &clients[usize::from(primary)];
    promote(writer, &[3, 4], primary).await;
    await_voters(writer, &GROWN_NODES).await;
    // The confirm is the last op so far, and the cut the one before it.
    let confirm_op = writer
        .get_cluster_members_page(&PageQuery::default())
        .await
        .expect("read the members")
        .revision;
    let cut_op = confirm_op - 1;
    let backups: Vec<usize> = STATIC_NODES
        .iter()
        .copied()
        .filter(|node| *node != primary)
        .map(usize::from)
        .collect();

    stop_nodes(harness, &backups);
    let mut head = confirm_op;
    for index in 0..3 {
        create_stream(writer, &format!("journal-only-{index}")).await;
        head += 1;
    }
    start_nodes(harness, &backups);
    let (snapshot_op, journal_op) = restart_entered_voter(harness).await;
    assert!(
        snapshot_op <= cut_op && journal_op == head,
        "a journal-only disk: snapshot op {snapshot_op}, journal op {journal_op}, cut op {cut_op}, head {head}"
    );
    stop_nodes(harness, &backups);
    create_stream(writer, "after-the-journal-only-restart").await;
    head += 1;

    let checkpoint_op = snapshot_op + CHECKPOINT_EVERY;
    assert!(head < checkpoint_op, "op {head} is past the checkpoint");
    let earlier = harness.node(3).stdout_plain();
    while head < checkpoint_op {
        create_stream(writer, &format!("to-the-checkpoint-{head}")).await;
        head += 1;
    }
    let checkpoint = await_output(harness, 3, &earlier, CHECKPOINT_MARKER).await;
    assert!(
        checkpoint.contains(&format!("checkpoint_op={checkpoint_op}")),
        "node 3 checkpointed another op than {checkpoint_op}: {checkpoint}"
    );
    start_nodes(harness, &backups);
    let restored = restart_entered_voter(harness).await;
    assert_eq!(
        restored,
        (checkpoint_op, checkpoint_op),
        "a snapshot-only disk"
    );
    stop_nodes(harness, &backups);
    create_stream(writer, "after-the-snapshot-only-restart").await;
    head += 1;

    for index in 0..2 {
        create_stream(writer, &format!("journal-tail-{index}")).await;
        head += 1;
    }
    start_nodes(harness, &backups);
    let restored = restart_entered_voter(harness).await;
    assert_eq!(
        restored,
        (checkpoint_op, head),
        "a snapshot with a journal tail"
    );
    stop_nodes(harness, &backups);
    create_stream(writer, "after-the-mixed-restart").await;
    let earlier = outputs(harness, GROWN_NODES.len());
    start_nodes(harness, &backups);
    for node in &backups {
        let output = &earlier[*node];
        await_output(
            harness,
            u8::try_from(*node).expect("node"),
            output,
            RECOVERY_BOUND,
        )
        .await;
    }

    let remaining_voter = logged_in(harness, 3).await;
    for (node, rest) in [(0, &[1, 2, 3, 4][..]), (1, &[2, 3, 4]), (2, &[3, 4])] {
        harness.node_mut(usize::from(node)).expect_exit();
        remove_voter(&remaining_voter, node, 3).await;
        await_voters(&remaining_voter, rest).await;
        let roster = remaining_voter
            .get_cluster_metadata()
            .await
            .expect("surviving roster");
        assert_eq!(
            roster
                .nodes
                .iter()
                .map(|member| member.replica_id)
                .collect::<Vec<_>>(),
            rest
        );
        assert_eq!(
            roster
                .nodes
                .iter()
                .find(|peer| peer.role == ClusterNodeRole::Leader)
                .map(|peer| peer.replica_id),
            Some(3)
        );
        let exit = harness
            .node_mut(usize::from(node))
            .wait_for_exit(BUDGET)
            .expect("removed voter exited");
        assert!(exit.success(), "voter {node} failed: {exit}");
    }
    drop(remaining_voter);
    drop(clients);
    for node in [3, 4] {
        harness.stop_node(node).expect("stop a node");
    }
    for node in [3, 4] {
        harness.start_node(node).expect("boot a remaining voter");
    }
    let remaining = logged_in(harness, 3).await;
    create_stream(&remaining, "committed-after-every-seed-left").await;
    await_voters(&remaining, &[3, 4]).await;
    let released = run(&remaining, |request_id, expected_revision| {
        ClusterAction::Evacuate(EvacuateClusterNode {
            request_id,
            expected_revision,
            node_id: node_id(0),
        })
    })
    .await;
    assert_eq!(released.state, ClusterOperationState::Completed);
    let disk = harness.node(0).data_path();
    fs::rename(&disk, disk.with_extension("released")).expect("isolate the retired disk");
    let empty = directory.join("fresh-join.toml");
    fs::write(&empty, "[cluster]\nnodes = []\n").expect("empty discovery roster");
    bind_with(harness, &remaining, 0, |joiner| {
        set_replica_key(joiner, &directory, 5);
        joiner.add_env("IGGY_CLUSTER_JOIN_ENDPOINT", original.to_string());
        joiner.add_env("IGGY_CONFIG_PATH", empty.to_string_lossy());
        for slot in STATIC_NODES {
            remove_roster_entry(joiner, usize::from(slot));
        }
    })
    .await;
    promote(&remaining, &[0], 3).await;
    await_voters(&remaining, &[0, 3, 4]).await;
    let replacement = harness.cluster_size() - 1;
    harness
        .stop_node(replacement)
        .expect("disconnect the new disk");
    set_replica_key(harness.node_mut(replacement), &directory, 0);
    let earlier = harness.node(3).stdout_plain();
    harness
        .start_node(replacement)
        .expect("present the former slot certificate");
    await_output(
        harness,
        3,
        &earlier,
        "Replica certificate does not match the announced slot",
    )
    .await;
    harness
        .stop_node(replacement)
        .expect("stop the refused replica");
    set_replica_key(harness.node_mut(replacement), &directory, 5);
    let earlier = harness.node(replacement).stdout_plain();
    harness
        .start_node(replacement)
        .expect("reconnect with the bound certificate");
    await_output(
        harness,
        u8::try_from(replacement).expect("harness index"),
        &earlier,
        RECOVERY_BOUND,
    )
    .await;
    harness
        .stop_node(4)
        .expect("require the replacement to vote");
    create_stream(&remaining, "committed-with-the-rebound-slot").await;
}

#[iggy_harness(
    cluster_nodes = 3,
    server(
        sharding.cpu_allocation = "0..1",
        cluster.auth.enabled = true,
        cluster.auth.shared_secret = "metadata-membership-test-secret-0123456789abcdef"
    )
)]
async fn given_maintenance_of_the_metadata_primary_node_when_it_drains_should_hand_the_metadata_primaryship_over(
    harness: &mut TestHarness,
) {
    let client = &logged_in(harness, 0).await;
    let primary = metadata_primary(harness, &STATIC_NODES).await;
    let request_id = ClusterRequestId::generate().expect("request id");
    let maintenance = admitted(client, BUDGET, |revision| {
        let maintenance = MaintainClusterNode {
            request_id,
            expected_revision: revision,
            node_id: node_id(primary),
        };
        async move { client.maintain_cluster_node(&maintenance).await }
    })
    .await;

    let deadline = Instant::now() + BUDGET;
    'handoff: loop {
        for node in STATIC_NODES.into_iter().filter(|node| *node != primary) {
            let client =
                HttpClient::login_root_no_redirect(node_url(harness, usize::from(node))).await;
            let response = client
                .get(&format!("/cluster/operations/{}", maintenance.operation_id))
                .await;
            if matches!(
                response.status(),
                reqwest::StatusCode::NOT_FOUND | reqwest::StatusCode::SERVICE_UNAVAILABLE
            ) {
                continue;
            }
            let operation: ClusterOperation = response
                .error_for_status()
                .expect("operation status")
                .json()
                .await
                .expect("read the operation");
            if operation.observation.observer_role == ClusterObserverRole::Primary
                && operation.observation.observer.get() == node
                && operation.placement.as_ref().is_some_and(|placement| {
                    placement.blocked_group != Some(METADATA_GROUP)
                        && matches!(
                            placement.stop,
                            Some(ClusterNodeStop::Assessed { safe: true, .. })
                        )
                })
            {
                break 'handoff;
            }
        }
        assert!(
            Instant::now() < deadline,
            "a new metadata primary never reported a safe stop for node {primary}"
        );
        sleep(POLL).await;
    }
    create_stream(client, "committed-after-the-handoff").await;
}

#[iggy_harness(
    cluster_nodes = 3,
    server(
        sharding.cpu_allocation = "0..1",
        cluster.auth.enabled = true,
        cluster.auth.shared_secret = "metadata-membership-test-secret-0123456789abcdef",
        metadata.journal_slots = "256"
    )
)]
async fn given_a_voter_offline_across_promotion_when_the_cut_leaves_the_wal_should_rejoin_from_a_snapshot(
    harness: &mut TestHarness,
) {
    let primary = metadata_primary(harness, &STATIC_NODES).await;
    let writer = logged_in(harness, usize::from(primary)).await;
    bind_learner(harness, &writer, 3).await;
    bind_learner(harness, &writer, 4).await;
    let returning = (primary + 1) % 3;
    stop_nodes(harness, &[usize::from(returning)]);
    promote(&writer, &[3, 4], primary).await;
    await_voters(&writer, &GROWN_NODES).await;
    for op in 0..=2 * CHECKPOINT_EVERY {
        create_stream(&writer, &format!("past-cut-{op}")).await;
    }
    let before = harness.node(usize::from(returning)).stdout_plain();
    start_nodes(harness, &[usize::from(returning)]);
    await_output(
        harness,
        returning,
        &before,
        "metadata state transfer installed",
    )
    .await;
    await_output(
        harness,
        returning,
        &before,
        "entered metadata configuration epoch",
    )
    .await;
    await_output(harness, returning, &before, RECOVERY_BOUND).await;
    stop_nodes(harness, &[3, 4]);
    create_stream(&writer, "with-the-returned-voter").await;
}

#[iggy_harness(
    cluster_nodes = 3,
    server(
        sharding.cpu_allocation = "0..1",
        cluster.auth.enabled = true,
        cluster.auth.shared_secret = "metadata-membership-test-secret-0123456789abcdef"
    )
)]
async fn given_a_stopped_learner_when_nodes_it_never_met_replace_every_voter_should_find_them_through_a_seed(
    harness: &mut TestHarness,
) {
    let founder = logged_in(harness, 0).await;
    bind_learner(harness, &founder, 3).await;
    stop_nodes(harness, &[3]);
    bind_learner(harness, &founder, 4).await;
    promote(&founder, &[4], 4).await;
    let newcomer = logged_in(harness, 4).await;
    await_voters(&newcomer, &[0, 1, 2, 4]).await;
    for (removed, voters) in [(0, &[1, 2, 4][..]), (1, &[2, 4]), (2, &[4])] {
        remove_voter(&newcomer, removed, 4).await;
        await_voters(&newcomer, voters).await;
    }
    create_stream(&newcomer, "after-the-swap").await;

    let seed = harness
        .node(4)
        .join_target()
        .expect("the replica endpoint of the only voter");
    harness
        .node_mut(3)
        .add_env("IGGY_CLUSTER_JOIN_SEEDS", format!("[{seed}]"));
    let before = harness.node(3).stdout_plain();
    start_nodes(harness, &[3]);
    await_output(harness, 3, &before, "named the current ones").await;
    await_output(
        harness,
        3,
        &before,
        "entered metadata configuration epoch 4",
    )
    .await;
    promote(&newcomer, &[3], 4).await;
    await_voters(&newcomer, &[4, 3]).await;
    create_stream(&newcomer, "with-the-returned-learner").await;
}

fn configure_pinned_voters(harness: &mut TestHarness, directory: &Path, sans: &[&str]) {
    let mut authority = CertificateParams::default();
    authority.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    authority
        .distinguished_name
        .push(DnType::CommonName, "membership CA");
    let signing_key = KeyPair::generate().expect("CA key");
    let ca = authority.self_signed(&signing_key).expect("CA");
    let ca_path = directory.join("ca.pem");
    fs::write(&ca_path, ca.pem()).expect("write CA");
    let issuer = Issuer::new(authority, signing_key);
    let mut pins = Vec::new();
    for slot in GROWN_NODES.into_iter().chain([5]) {
        let key = KeyPair::generate().expect("replica key");
        let mut params =
            CertificateParams::new(sans.iter().map(|san| (*san).to_owned()).collect::<Vec<_>>())
                .expect("replica SAN");
        params
            .distinguished_name
            .push(DnType::CommonName, format!("replica {slot}"));
        let leaf = params
            .signed_by(&key, &issuer)
            .expect("replica certificate");
        fs::write(directory.join(format!("replica-{slot}.pem")), leaf.pem())
            .expect("write replica certificate");
        fs::write(
            directory.join(format!("replica-{slot}.key")),
            key.serialize_pem(),
        )
        .expect("write replica key");
        if STATIC_NODES.contains(&slot) {
            pins.push(hex::encode(digest(&SHA256, leaf.der()).as_ref()));
        }
    }
    for slot in STATIC_NODES {
        let node = harness.node_mut(usize::from(slot));
        node.add_env("IGGY_CLUSTER_TLS_ENABLED", "true");
        node.add_env("IGGY_CLUSTER_TLS_SELF_SIGNED", "false");
        node.add_env("IGGY_CLUSTER_TLS_CA_FILE", ca_path.to_string_lossy());
        node.add_env(
            "IGGY_CLUSTER_TLS_VOTER_CERTIFICATE_SHA256",
            format!("[{}]", pins.join(",")),
        );
        set_replica_key(node, directory, slot);
    }
}

fn set_replica_key(node: &mut ServerHandle, directory: &Path, slot: u8) {
    node.add_env(
        "IGGY_CLUSTER_TLS_CERT_FILE",
        directory
            .join(format!("replica-{slot}.pem"))
            .to_string_lossy(),
    );
    node.add_env(
        "IGGY_CLUSTER_TLS_KEY_FILE",
        directory
            .join(format!("replica-{slot}.key"))
            .to_string_lossy(),
    );
}

async fn static_clients(harness: &TestHarness) -> Vec<TcpClient> {
    let mut clients = Vec::with_capacity(STATIC_NODES.len());
    for node in STATIC_NODES {
        clients.push(logged_in(harness, usize::from(node)).await);
    }
    clients
}

pub(super) fn use_dns_roster(harness: &mut TestHarness) {
    let size = harness.cluster_size();
    for slot in 0..size {
        let node = harness.node_mut(slot);
        for index in 0..size {
            node.remove_env(format!("IGGY_CLUSTER_NODES_{index}_IP"));
            node.add_env(format!("IGGY_CLUSTER_NODES_{index}_HOSTNAME"), "localhost");
        }
    }
}

fn use_dns_endpoint(joiner: &mut ServerHandle) {
    let port = joiner.join_endpoint().expect("reserved endpoint").port();
    joiner.add_env("IGGY_CLUSTER_JOIN_ENDPOINT", format!("localhost:{port}"));
}

pub(super) async fn bind_learner(harness: &mut TestHarness, client: &TcpClient, slot: u8) {
    bind_with(harness, client, slot, |_| {}).await;
}

pub(super) async fn bind_with(
    harness: &mut TestHarness,
    client: &TcpClient,
    slot: u8,
    configure: impl FnOnce(&mut ServerHandle),
) {
    let initial = client
        .get_cluster_members_page(&PageQuery::default())
        .await
        .expect("read the members");
    let mut joiner = harness.node(0).joiner(slot).expect("reserve joiner ports");
    configure(&mut joiner);
    let replica = joiner.join_target().expect("replica endpoint");
    let port = |address: Option<SocketAddr>| address.map_or(0, |address| address.port());
    let secret = JoinGrantSecret::generate().expect("join grant");
    let mut request = admission(initial.revision, &replica.host().to_string());
    request.requested_slot = Some(node_id(slot));
    request.endpoint.name = format!("node-{slot}");
    request.endpoint.replica = replica.port();
    request.endpoint.tcp = port(joiner.tcp_addr());
    request.endpoint.http = port(joiner.http_addr());
    request.endpoint.quic = port(joiner.quic_addr());
    request.endpoint.websocket = port(joiner.websocket_addr());
    request.grant_verifier = secret.verifier(initial.cluster_id);
    let committed = client
        .admit_cluster_node(&request)
        .await
        .expect("reserve the slot");
    let seeds = initial
        .members
        .items
        .iter()
        .filter(|member| member.committed_role == ClusterCommittedRole::Voter)
        .map(|member| {
            member
                .endpoint
                .replica_target()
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
    joiner.add_env(JOIN_SECRET_ENV, secret.expose_hex());
    let node = harness.add_node(joiner);
    harness.start_node(node).expect("boot the joiner");
    let deadline = Instant::now() + BUDGET;
    loop {
        let page = client
            .get_cluster_members_page(&PageQuery::default())
            .await
            .expect("read the members");
        if page.members.items.iter().any(|member| {
            member.node_id == committed.node_id
                && member.committed_role == ClusterCommittedRole::Learner
        }) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "no seed bound node {slot}'s disk"
        );
        sleep(POLL).await;
    }
    harness.node_mut(node).remove_env(JOIN_SECRET_ENV);
}

async fn admit_voter_change<F, Attempt>(client: &TcpClient, attempt: F)
where
    F: Fn(u64) -> Attempt,
    Attempt: Future<Output = Result<ClusterMutation, IggyError>>,
{
    tokio::time::timeout(BUDGET, async {
        loop {
            let revision = client
                .get_cluster_members_page(&PageQuery::default())
                .await
                .expect("members")
                .revision;
            match attempt(revision).await {
                Ok(_) => break,
                Err(
                    IggyError::ClusterNodeStorageUnknown
                    | IggyError::ClusterMetadataQuorumUnavailable
                    | IggyError::ClusterRevisionChanged,
                ) => sleep(POLL).await,
                Err(error) => panic!("voter change refused: {error}"),
            }
        }
    })
    .await
    .expect("the target voters never reached a viable quorum");
}

pub(super) async fn promote(client: &TcpClient, nodes: &[u8], primary_node: u8) {
    let request_id = ClusterRequestId::generate().expect("request id");
    admit_voter_change(client, |revision| {
        let promotion = PromoteMetadataVoters {
            request_id,
            expected_revision: revision,
            nodes: nodes.iter().copied().map(node_id).collect(),
            primary_node: node_id(primary_node),
        };
        async move { client.promote_metadata_voters(&promotion).await }
    })
    .await;
}

pub(super) async fn remove_voter(client: &TcpClient, node: u8, primary_node: u8) {
    let request_id = ClusterRequestId::generate().expect("request id");
    admit_voter_change(client, |revision| {
        let removal = RemoveMetadataVoter {
            request_id,
            expected_revision: revision,
            node: node_id(node),
            primary_node: node_id(primary_node),
        };
        async move { client.remove_metadata_voter(&removal).await }
    })
    .await;
}

async fn move_partition(
    client: &TcpClient,
    stream_id: u32,
    topic_id: u32,
    targets: &[u8],
) -> ClusterMutation {
    let request_id = ClusterRequestId::generate().expect("request id");
    admitted(client, BUDGET, |revision| {
        let movement = MoveClusterPartition {
            request_id,
            expected_revision: revision,
            stream_id,
            topic_id,
            partition_id: 0,
            target_nodes: targets.iter().copied().map(node_id).collect(),
            primary_node: node_id(targets[0]),
        };
        async move { client.move_cluster_partition(&movement).await }
    })
    .await
}

async fn await_completed(client: &TcpClient, operation_id: u64) {
    let deadline = Instant::now() + BUDGET;
    loop {
        let operation = read_operation(client, operation_id).await;
        if operation.state == ClusterOperationState::Completed {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "operation {operation_id} never completed: {operation:?}"
        );
        sleep(POLL).await;
    }
}

pub(super) async fn await_voters(client: &TcpClient, expected: &[u8]) {
    let expected: BTreeSet<u8> = expected.iter().copied().collect();
    let deadline = Instant::now() + BUDGET;
    loop {
        if let Ok(page) = client.get_cluster_members_page(&PageQuery::default()).await {
            let voters: BTreeSet<u8> = page
                .members
                .items
                .iter()
                .filter(|member| member.committed_role == ClusterCommittedRole::Voter)
                .map(|member| member.node_id.get())
                .collect();
            if voters == expected {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "the voters are {voters:?}, not {expected:?}"
            );
        }
        assert!(Instant::now() < deadline, "the members never answered");
        sleep(POLL).await;
    }
}

pub(super) async fn metadata_primary(harness: &TestHarness, nodes: &[u8]) -> u8 {
    let deadline = Instant::now() + BUDGET;
    loop {
        let mut observations = Vec::with_capacity(nodes.len());
        for node in nodes {
            let session =
                HttpClient::login_root_no_redirect(node_url(harness, usize::from(*node))).await;
            let response = session.get("/cluster/members").await;
            match response.json::<ClusterMembers>().await {
                Ok(page) if page.observation.observer_role == ClusterObserverRole::Primary => {
                    return page.observation.observer.get();
                }
                Ok(page) => observations.push(format!("{:?}", page.observation)),
                Err(error) => observations.push(error.to_string()),
            }
        }
        assert!(
            Instant::now() < deadline,
            "no node serves as metadata primary: {observations:?}"
        );
        sleep(POLL).await;
    }
}

async fn read_operation(client: &TcpClient, operation_id: u64) -> ClusterOperation {
    client
        .get_cluster_operation(
            ClusterOperationSelector::Operation(operation_id),
            &PageQuery::default(),
        )
        .await
        .expect("read the operation")
}

pub(super) async fn create_stream(client: &TcpClient, name: &str) {
    let deadline = Instant::now() + BUDGET;
    loop {
        match client
            .create_stream(name, &StreamCreateOptions::default())
            .await
        {
            Ok(_) | Err(IggyError::StreamNameAlreadyExists(_)) => return,
            Err(error) => {
                assert!(
                    Instant::now() < deadline,
                    "stream {name} never committed: {error}"
                );
                sleep(POLL).await;
            }
        }
    }
}

fn stop_nodes(harness: &mut TestHarness, nodes: &[usize]) {
    for node in nodes {
        harness.stop_node(*node).expect("stop a node");
    }
}

fn start_nodes(harness: &mut TestHarness, nodes: &[usize]) {
    for node in nodes {
        harness.start_node(*node).expect("boot a node");
    }
}

async fn restart_entered_voter(harness: &mut TestHarness) -> (u64, u64) {
    let earlier = harness.node(3).stdout_plain();
    harness.kill_node(3).expect("crash the entered voter");
    harness.start_node(3).expect("boot the entered voter");
    let line = await_output(
        harness,
        3,
        &earlier,
        "Node 3 recovered metadata from snapshot op ",
    )
    .await;
    await_output(
        harness,
        3,
        &earlier,
        "Node 3 votes in metadata configuration epoch 1 with voters [0, 1, 2, 3, 4].",
    )
    .await;
    await_output(harness, 3, &earlier, RECOVERY_BOUND).await;
    let (snapshot, journal) = line
        .split_once("Node 3 recovered metadata from snapshot op ")
        .and_then(|(_, rest)| rest.split_once(" and the journal through op "))
        .expect("the recovery line");
    let journal = journal.split_once('.').map_or(journal, |(op, _)| op);
    (
        snapshot.parse().expect("snapshot op"),
        journal.parse().expect("journal op"),
    )
}

pub(super) async fn await_output(
    harness: &TestHarness,
    node: u8,
    earlier: &str,
    marker: &str,
) -> String {
    let deadline = Instant::now() + BUDGET;
    loop {
        let output = output_since(harness.node(usize::from(node)).stdout_plain(), earlier);
        if let Some(line) = output.lines().find(|line| line.contains(marker)) {
            return line.to_owned();
        }
        assert!(
            Instant::now() < deadline,
            "node {node} never logged {marker:?}"
        );
        sleep(POLL).await;
    }
}

fn outputs(harness: &TestHarness, count: usize) -> Vec<String> {
    (0..count)
        .map(|node| harness.node(node).stdout_plain())
        .collect()
}

pub(super) fn refused_boot(harness: &mut TestHarness, node: usize) -> String {
    match harness.start_node(node) {
        Ok(()) => {}
        Err(TestBinaryError::ProcessCrashed {
            exit_code: Some(code),
            stderr,
            ..
        }) if code != 0 => return stderr,
        Err(error) => panic!("start node {node}: {error}"),
    }
    let server = harness.node_mut(node);
    server.expect_exit();
    let status = server
        .wait_for_exit(BUDGET)
        .expect("the node refuses to boot");
    assert!(!status.success(), "node {node} booted");
    server.collect_logs().1
}

async fn endpoints(harness: &TestHarness, nodes: &[u8]) -> Vec<ClusterNodeEndpoint> {
    let client = logged_in(harness, 0).await;
    let page = client
        .get_cluster_members_page(&PageQuery::default())
        .await
        .expect("read the members");
    nodes
        .iter()
        .map(|node| {
            page.members
                .items
                .iter()
                .find(|member| member.node_id.get() == *node)
                .expect("a member")
                .endpoint
                .clone()
        })
        .collect()
}

fn remove_roster_entry(server: &mut ServerHandle, index: usize) {
    for key in ROSTER_KEYS.into_iter().chain(["HOSTNAME"]) {
        server.remove_env(format!("IGGY_CLUSTER_NODES_{index}_{key}"));
    }
}

fn roster_entry(endpoint: &ClusterNodeEndpoint) -> Vec<(&'static str, String)> {
    let node = endpoint
        .name
        .strip_prefix("node-")
        .expect("a harness node name")
        .to_owned();
    let values = [
        endpoint.name.clone(),
        endpoint.ip.clone(),
        node,
        endpoint.tcp.to_string(),
        endpoint.replica.to_string(),
        endpoint.http.to_string(),
        endpoint.quic.to_string(),
        endpoint.websocket.to_string(),
    ];
    let mut keys = ROSTER_KEYS;
    if endpoint.replica_endpoint().is_none() {
        keys[1] = "HOSTNAME";
    }
    keys.into_iter()
        .zip(values)
        .filter(|(key, value)| !(key.starts_with("PORTS_") && value == "0"))
        .collect()
}

pub(super) async fn logged_in(harness: &TestHarness, node: usize) -> TcpClient {
    let address = harness.node(node).tcp_addr().expect("tcp address");
    let deadline = Instant::now() + BUDGET;
    loop {
        let client = connect_without_login(address).await;
        match client
            .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
            .await
        {
            Ok(_) => return client,
            Err(error) => {
                assert!(
                    Instant::now() < deadline,
                    "node {node} never took the login: {error}"
                );
                sleep(POLL).await;
            }
        }
    }
}

fn node_id(node: u8) -> ClusterNodeId {
    ClusterNodeId::try_from(node).expect("node id")
}

#[iggy_harness(cluster_nodes=3,server(sharding.cpu_allocation="0..1",cluster.auth.enabled=true,cluster.auth.shared_secret="metadata-membership-test-secret-0123456789abcdef"))]
async fn given_an_offline_voter_when_discovering_the_roster_should_match_the_primary_observation(
    harness: &mut TestHarness,
) {
    let primary = metadata_primary(harness, &STATIC_NODES).await;
    let client = logged_in(harness, usize::from(primary)).await;
    let stopped = (primary + 1) % 3;
    harness
        .stop_node(usize::from(stopped))
        .expect("stop a backup");
    tokio::time::timeout(BUDGET, async {
        loop {
            let page = client
                .get_cluster_members_page(&PageQuery::default())
                .await
                .expect("members");
            if page.members.items.iter().any(|member| {
                member.node_id.get() == stopped
                    && member.observation.reachability == ClusterReachability::Unreachable
            }) {
                let roster = client.get_cluster_metadata().await.expect("metadata");
                let entry = roster
                    .nodes
                    .iter()
                    .find(|node| node.replica_id == stopped)
                    .expect("retained voter");
                assert_eq!(entry.status, ClusterNodeStatus::Unreachable);
                break;
            }
            sleep(POLL).await;
        }
    })
    .await
    .expect("the primary observed the offline voter");
}

#[iggy_harness(cluster_nodes=3,server(sharding.cpu_allocation="0..1",cluster.auth.enabled=true,cluster.auth.shared_secret="metadata-membership-test-secret-0123456789abcdef"))]
async fn given_a_removed_voter_when_repromoting_the_same_disk_should_refuse_and_leave_the_roster_unchanged(
    harness: &mut TestHarness,
) {
    let primary = metadata_primary(harness, &STATIC_NODES).await;
    let client = logged_in(harness, usize::from(primary)).await;
    bind_learner(harness, &client, 3).await;
    promote(&client, &[3], primary).await;
    await_voters(&client, &[0, 1, 2, 3]).await;
    harness.node_mut(3).expect_exit();
    remove_voter(&client, 3, primary).await;
    await_voters(&client, &STATIC_NODES).await;
    let before = client
        .get_cluster_members_page(&PageQuery::default())
        .await
        .expect("members");
    let result = client
        .promote_metadata_voters(&PromoteMetadataVoters {
            request_id: ClusterRequestId::generate().expect("request id"),
            expected_revision: before.revision,
            nodes: vec![ClusterNodeId::try_from(3).expect("slot")],
            primary_node: ClusterNodeId::try_from(primary).expect("primary"),
        })
        .await;
    assert!(
        matches!(result, Err(IggyError::ClusterMetadataVoterRemoved)),
        "{result:?}"
    );
    let after = client
        .get_cluster_members_page(&PageQuery::default())
        .await
        .expect("members");
    assert_eq!(after.revision, before.revision);
    assert_eq!(after.active_operation, None);
}

#[iggy_harness(cluster_nodes=3,server(sharding.cpu_allocation="0..1",cluster.auth.enabled=true,cluster.auth.shared_secret="metadata-membership-test-secret-0123456789abcdef"))]
async fn given_a_staged_learner_when_cancelling_a_move_should_keep_writes_and_allow_another_move(
    harness: &mut TestHarness,
) {
    let client = logged_in(harness, 0).await;
    let (stream_id, topic_id) = create_topic(
        &client,
        STREAM_NAME,
        TOPIC_NAME,
        &TopicCreateOptions {
            partitions_count: Some(1),
            replication_factor: Some(3),
            durability: Durability::Persisted,
            ..TopicCreateOptions::default()
        },
    )
    .await;
    let stream = Identifier::numeric(stream_id).expect("stream");
    let topic = Identifier::numeric(topic_id).expect("topic");
    send(&client, &stream, &topic, 0, 0..20).await;
    bind_learner(harness, &client, 3).await;
    let first = move_partition(&client, stream_id, topic_id, &[0, 1, 3]).await;
    let operation_id = first.operation_id;
    tokio::time::timeout(BUDGET, async {
        loop {
            let progress = movement(&client, operation_id).await;
            assert_eq!(progress.phase, ClusterGroupMovePhase::Staging);
            if progress.missing_nodes.is_empty() {
                break;
            }
            sleep(POLL).await;
        }
    })
    .await
    .expect("learner staged before cancellation");
    harness.stop_node(3).expect("stop the incoming learner");
    let request_id = ClusterRequestId::generate().expect("cancel request");
    let cancelled = admitted(&client, BUDGET, |expected_revision| {
        let client = &client;
        async move {
            client
                .cancel_cluster_operation(&CancelClusterOperation {
                    request_id,
                    expected_revision,
                    operation_id,
                })
                .await
        }
    })
    .await;
    assert_eq!(cancelled.operation_id, operation_id);
    tokio::time::timeout(BUDGET, async {
        loop {
            let operation = read_operation(&client, operation_id).await;
            if operation.state == ClusterOperationState::Abandoned {
                break;
            }
            sleep(POLL).await;
        }
    })
    .await
    .expect("source committed the abandonment");
    send(&client, &stream, &topic, 0, 20..21).await;
    harness.start_node(3).expect("restart the incoming learner");
    promote(&client, &[3], 0).await;
    await_voters(&client, &[0, 1, 2, 3]).await;
    let second = move_partition(&client, stream_id, topic_id, &[0, 1, 3]).await;
    assert!(second.operation_id > first.operation_id);
    await_completed(&client, second.operation_id).await;
    expect_messages(&client, &stream, &topic, 0, 21).await;
}
