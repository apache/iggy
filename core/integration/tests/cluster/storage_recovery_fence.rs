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

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use iggy::prelude::*;
use integration::harness::{TestHarness, disk};
use integration::iggy_harness;
use tokio::time::{Instant, sleep};

use super::client_table_restart::{commit_request, create_stream_payload, register, tcp_addr};
use super::partition_primary_routing::partition_route;
use super::replication_factor::{root_client, send_within};
use super::{STORAGE_REVISION_PENDING, storage_revision, wait_for_proven_storage};

/// Enough committed ops for `journal_slots = 256` to checkpoint every node, so
/// a wiped voter can only catch up by state transfer.
const OPS_BEFORE_WIPE: u64 = 220;
const STREAM_NAME: &str = "fence-stream";
const TOPIC_NAME: &str = "fence-topic";
const PARTITION_ID: u32 = 0;
const INSTALLED_MARKER: &str = "metadata state transfer installed";
/// Several recovery probe rounds of the rebooted voter.
const FENCE_HOLD: Duration = Duration::from_secs(5);
const READ_ONLY_DIRECTORY: u32 = 0o555;
const WRITABLE_DIRECTORY: u32 = 0o755;
const BOOT_TIMEOUT: Duration = Duration::from_secs(30);
const TRANSFER_BUDGET: Duration = Duration::from_secs(30);
const CONVERGE_TIMEOUT: Duration = Duration::from_secs(60);
const POLL_INTERVAL: Duration = Duration::from_millis(200);

/// A wiped voter cannot tell whether it voted in a view it no longer
/// remembers, so one peer's answer cannot establish its view in a group of
/// three. It waits while the other peer is down and installs once it is back.
#[iggy_harness(cluster_nodes = 3, server(metadata.journal_slots = "256"))]
async fn given_a_wiped_voter_with_one_peer_down_when_it_reboots_should_wait_then_install_after_the_peer_returns(
    harness: &mut TestHarness,
) {
    let (mut stream, session) = register(tcp_addr(harness)).await;
    for request in 1..=OPS_BEFORE_WIPE {
        commit_request(
            &mut stream,
            session,
            request,
            &create_stream_payload(&format!("fence-{request}")),
        )
        .await;
    }
    drop(stream);

    harness
        .stop_node(1)
        .expect("stop one peer of the wiped voter");
    harness
        .restart_node_from_clean_slate(2)
        .expect("reboot the voter on an empty disk");
    let wiped = harness.node(2).data_path();

    let hold_until = Instant::now() + FENCE_HOLD;
    while Instant::now() < hold_until {
        assert!(
            !harness.node(2).stdout_contains(INSTALLED_MARKER),
            "the wiped voter installed a transfer with one peer down"
        );
        assert_eq!(
            storage_revision(&wiped),
            Some(STORAGE_REVISION_PENDING),
            "the wiped voter proved its storage with one peer down"
        );
        sleep(POLL_INTERVAL).await;
    }

    harness.start_node(1).expect("bring the peer back");
    let deadline = Instant::now() + TRANSFER_BUDGET;
    while !harness.node(2).stdout_contains(INSTALLED_MARKER) {
        assert!(
            Instant::now() < deadline,
            "the wiped voter did not install a transfer within {TRANSFER_BUDGET:?} of its peer \
             returning"
        );
        sleep(POLL_INTERVAL).await;
    }
    wait_for_proven_storage(&wiped).await;
}

/// An intact voter that restarts while a peer is down cannot tell its disk from
/// an older copy, so it waits for that peer as a wiped one does, names it, and
/// rejoins once it returns.
#[iggy_harness(cluster_nodes = 3)]
async fn given_an_intact_voter_with_one_peer_down_when_it_restarts_should_wait_then_rejoin_after_the_peer_returns(
    harness: &mut TestHarness,
) {
    let (mut stream, session) = register(tcp_addr(harness)).await;
    for request in 1..=3 {
        commit_request(
            &mut stream,
            session,
            request,
            &create_stream_payload(&format!("intact-{request}")),
        )
        .await;
    }
    drop(stream);

    harness
        .stop_node(1)
        .expect("stop one peer of the restarting voter");
    harness
        .restart_node(2)
        .expect("restart the voter with its data intact");
    let intact = harness.node(2).data_path();

    let deadline = Instant::now() + BOOT_TIMEOUT;
    loop {
        assert_eq!(
            storage_revision(&intact),
            Some(STORAGE_REVISION_PENDING),
            "the restarted voter rejoined with one peer down"
        );
        let log = harness.node(2).stdout_plain();
        if log
            .rsplit_once("The disk of this node has storage incarnation")
            .is_some_and(|(_, boot)| boot.contains("Node 2 waits for nodes"))
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "this boot never named its missing peer"
        );
        sleep(POLL_INTERVAL).await;
    }

    harness.start_node(1).expect("bring the peer back");
    wait_for_proven_storage(&intact).await;
}

/// A voter that was down when a delete committed learns of the delete only
/// while it catches up, before its partitions open. The files of the deleted
/// partition must still go.
#[iggy_harness(cluster_nodes = 3)]
async fn given_a_stream_deleted_while_a_voter_is_down_when_the_voter_restarts_should_remove_its_partition_files(
    harness: &mut TestHarness,
) {
    let client = harness.tcp_root_client().await.expect("root client");
    let stream_name = Identifier::named(STREAM_NAME).expect("stream name");
    let topic_name = Identifier::named(TOPIC_NAME).expect("topic name");
    client
        .create_stream(STREAM_NAME, &StreamCreateOptions::default())
        .await
        .expect("create the stream");
    client
        .create_topic(
            &stream_name,
            TOPIC_NAME,
            &TopicCreateOptions {
                partitions_count: Some(1),
                ..TopicCreateOptions::default()
            },
        )
        .await
        .expect("create the topic");
    let stream_id = client
        .get_stream(&stream_name)
        .await
        .expect("read the stream")
        .expect("the stream exists")
        .id;
    let topic_id = client
        .get_topic(&stream_name, &topic_name)
        .await
        .expect("read the topic")
        .expect("the topic exists")
        .id;
    let leader = disk::leader_node_index(harness).await;
    let voter = (1..harness.cluster_size())
        .find(|node| *node != leader)
        .expect("a backup other than the client's node");
    let data_path = harness.node(voter).data_path();
    let partition_dir = partition_path(&data_path, stream_id, topic_id);
    wait_until(
        || partition_dir.exists(),
        BOOT_TIMEOUT,
        "the backup did not build the partition",
    )
    .await;

    harness.stop_node(voter).expect("stop the backup");
    client
        .delete_stream(&stream_name)
        .await
        .expect("the other two voters commit the delete");
    harness.start_node(voter).expect("restart the backup");

    let deadline = Instant::now() + CONVERGE_TIMEOUT;
    while partition_dir.exists() {
        assert!(
            Instant::now() < deadline,
            "the restarted backup kept {} of a partition deleted while it was down for \
             {CONVERGE_TIMEOUT:?}, storage revision {:?}",
            partition_dir.display(),
            storage_revision(&data_path)
        );
        sleep(POLL_INTERVAL).await;
    }
}

#[iggy_harness(cluster_nodes = 5, server(sharding.cpu_allocation = "2"))]
async fn given_a_refused_partition_copy_when_an_intact_backup_restarts_should_rejoin_before_the_copy_is_rebuilt(
    harness: &mut TestHarness,
) {
    let voters = [0, 1, 2, 3, 4];
    create_partition_on(harness, &voters).await;
    wait_for_builders(harness, &voters).await;
    assert_takes_writes(harness).await;
    let client = root_client(harness, 0).await;
    let primary = partition_route(
        &client,
        &Identifier::named(STREAM_NAME).unwrap(),
        &Identifier::named(TOPIC_NAME).unwrap(),
        PARTITION_ID,
    )
    .await
    .primary_replica;
    let mut backups = voters
        .into_iter()
        .filter(|node| *node != usize::from(primary));
    let refused = backups.next().expect("first backup");
    let restarting = backups.next().expect("second backup");
    drop(client);

    harness
        .stop_node(refused)
        .expect("stop the backup before changing its disk");
    let data_path = harness.node(refused).data_path();
    let dir = partition_path(&data_path, 0, 0);
    let mut record = fs::read(data_path.join("metadata/superblock.a"))
        .expect("read a framed superblock record from the stopped voter");
    record[5] ^= 1;
    fs::write(dir.join("superblock.a"), record).expect("install the unknown-version slot");
    harness
        .start_node(refused)
        .expect("start the node with a damaged copy");
    wait_until(
        || {
            harness
                .node(refused)
                .stdout_contains("recovery refused this partition")
        },
        CONVERGE_TIMEOUT,
        "the damaged copy was never refused",
    )
    .await;
    harness
        .restart_node(restarting)
        .expect("restart the intact backup");
    wait_until(
        || {
            harness
                .node(restarting)
                .stdout_contains(disk::PARTITION_RECOVERED_MARKER)
        },
        CONVERGE_TIMEOUT,
        "the intact copy stayed fenced with a live primary and one refused copy",
    )
    .await;

    harness
        .stop_node(refused)
        .expect("stop the node before rebuilding");
    fs::rename(&dir, dir.with_extension("damaged")).expect("preserve the refused copy");
    harness
        .start_node(refused)
        .expect("start the node to rebuild the copy");
    wait_until(
        || {
            harness
                .node(refused)
                .stdout_contains("partition state transfer installed")
        },
        CONVERGE_TIMEOUT,
        "the node did not install the replacement partition",
    )
    .await;
    assert_takes_writes(harness).await;
}

#[iggy_harness(cluster_nodes = 3, server(cluster.default_replication_factor = "1"))]
async fn given_a_singleton_owner_that_never_built_its_partition_when_restarting_should_take_writes(
    harness: &mut TestHarness,
) {
    let streams_dirs = create_partition_on(harness, &[]).await;
    restart_voters(harness, &streams_dirs, None).await;
    assert_takes_writes(harness).await;
}

/// No member can create the partition's directory before the restart, so none
/// records its initialization and none acknowledged a message of it.
#[iggy_harness(cluster_nodes = 3)]
async fn given_a_partition_no_member_initialized_when_the_whole_cluster_restarts_should_take_writes(
    harness: &mut TestHarness,
) {
    let streams_dirs = create_partition_on(harness, &[]).await;
    restart_voters(harness, &streams_dirs, None).await;
    assert_takes_writes(harness).await;
}

/// Only node 0 builds the partition before the restart. The other two hold no
/// record of it and vote with placeholders, and at most one of them can have
/// acknowledged anything, so node 0 elects with them and transfers its copy.
#[iggy_harness(cluster_nodes = 3)]
async fn given_a_partition_one_member_built_when_the_whole_cluster_restarts_should_take_writes(
    harness: &mut TestHarness,
) {
    let streams_dirs = create_partition_on(harness, &[0]).await;
    wait_for_builders(harness, &[0]).await;

    restart_voters(harness, &streams_dirs, None).await;
    assert_takes_writes(harness).await;
}

#[iggy_harness(cluster_nodes = 3)]
async fn given_one_builder_when_the_roster_restarts_with_one_disk_wiped_should_take_writes(
    harness: &mut TestHarness,
) {
    let streams_dirs = create_partition_on(harness, &[0]).await;
    wait_for_builders(harness, &[0]).await;
    restart_voters(harness, &streams_dirs, Some(2)).await;
    assert_takes_writes(harness).await;
}

#[iggy_harness(cluster_nodes = 3)]
async fn given_no_builders_when_the_roster_restarts_with_one_disk_wiped_should_take_writes(
    harness: &mut TestHarness,
) {
    let streams_dirs = create_partition_on(harness, &[]).await;
    restart_voters(harness, &streams_dirs, Some(2)).await;
    assert_takes_writes(harness).await;
}

#[iggy_harness(cluster_nodes = 7, server(sharding.cpu_allocation = "2"))]
async fn given_four_unbuilt_copies_when_the_idle_primary_crashes_before_transfer_should_take_writes(
    harness: &mut TestHarness,
) {
    let builders = [0, 1, 2];
    let streams_dirs = create_partition_on(harness, &builders).await;
    wait_for_builders(harness, &builders).await;
    restart_voters(harness, &streams_dirs, None).await;
    // An empty transfer lands in milliseconds and its mark goes right after, so
    // the marks are held until the primary is down.
    wait_for_builders(harness, &[3, 4, 5, 6]).await;
    let marks: Vec<PathBuf> = (3..7)
        .map(|node| history_mark(&harness.node(node).data_path()))
        .collect();
    set_marks_mode(&marks, READ_ONLY_DIRECTORY);
    wait_until(
        || (3..7).all(|node| harness.node(node).stdout_contains("adopted a live view while awaiting transfer; requesting partition state transfer")),
        CONVERGE_TIMEOUT,
        "the four unbuilt copies never adopted the idle partition's view",
    ).await;
    let client = root_client(harness, builders[0]).await;
    let stream = Identifier::named(STREAM_NAME).unwrap();
    let topic = Identifier::named(TOPIC_NAME).unwrap();
    let primary = usize::from(
        partition_route(&client, &stream, &topic, PARTITION_ID)
            .await
            .primary_replica,
    );
    assert!(builders.contains(&primary));
    let survivor = builders.into_iter().find(|node| *node != primary).unwrap();
    let writer = root_client(harness, survivor).await;
    drop(client);
    for mark in &marks {
        assert!(mark.is_file(), "{} went before the crash", mark.display());
    }
    harness.kill_node(primary).expect("crash the idle primary");
    set_marks_mode(&marks, WRITABLE_DIRECTORY);
    harness.start_node(primary).expect("restart the primary");
    send_within(
        &writer,
        &stream,
        &topic,
        PARTITION_ID,
        "after-primary-crash",
        CONVERGE_TIMEOUT,
    )
    .await;
}

/// The roster elects the partition fresh, and the whole cluster restarts again
/// before any write. No member acknowledged anything, so the partition must
/// elect again rather than wait for a member that kept its history.
#[iggy_harness(cluster_nodes = 3)]
async fn given_a_partition_elected_fresh_when_the_whole_cluster_restarts_again_before_any_write_should_take_writes(
    harness: &mut TestHarness,
) {
    let streams_dirs = create_partition_on(harness, &[]).await;
    restart_voters(harness, &streams_dirs, None).await;
    let client = harness.tcp_root_client().await.expect("root client");
    let stream_name = Identifier::named(STREAM_NAME).expect("stream name");
    let topic_name = Identifier::named(TOPIC_NAME).expect("topic name");
    let stream_id = client
        .get_stream(&stream_name)
        .await
        .expect("read the stream")
        .expect("the stream exists")
        .id;
    let topic_id = client
        .get_topic(&stream_name, &topic_name)
        .await
        .expect("read the topic")
        .expect("the topic exists")
        .id;
    drop(client);
    let elected = format!(
        "Partition {PARTITION_ID} of topic {topic_id} in stream {stream_id} left storage recovery"
    );
    wait_until(
        || (0..harness.cluster_size()).all(|node| harness.node(node).stdout_contains(&elected)),
        CONVERGE_TIMEOUT,
        "the fresh election never finished on every voter",
    )
    .await;

    restart_voters(harness, &streams_dirs, None).await;
    assert_takes_writes(harness).await;
}

/// A voter that will not return blocks a restarted voter of a group of three
/// until the restarted voter retires it. The survivor agrees, the group commits
/// on two voters, the lost voter's old disk is refused, and it rejoins once its
/// data directory is empty.
#[iggy_harness(cluster_nodes = 3)]
async fn given_a_lost_voter_when_a_restarted_voter_retires_it_should_commit_and_refuse_its_old_disk(
    harness: &mut TestHarness,
) {
    const SURVIVOR: usize = 0;
    const RESTARTED: usize = 1;
    const LOST: usize = 2;
    let client = harness.tcp_root_client().await.expect("root client");
    client
        .create_stream("before-the-loss", &StreamCreateOptions::default())
        .await
        .expect("three voters commit");

    harness.stop_node(LOST).expect("lose a voter");
    harness
        .restart_node(RESTARTED)
        .expect("restart a second voter");
    wait_for_log_of_this_boot(harness, RESTARTED, "Node 1 waits for nodes [2]").await;

    harness
        .restart_node_with_args(RESTARTED, &["--lost-voter", "2"])
        .expect("restart the waiting voter retiring the lost one");
    wait_for_proven_storage(&harness.node(RESTARTED).data_path()).await;
    assert!(
        harness
            .node(SURVIVOR)
            .stdout_contains("Node 0 retires node 2 as lost at the request of node 1")
    );
    client
        .create_stream("after-the-retirement", &StreamCreateOptions::default())
        .await
        .expect("two voters commit once the lost one is retired");

    let lost = harness.node(LOST).data_path();
    harness.start_node(LOST).expect("return the old disk");
    wait_for_log_of_this_boot(
        harness,
        LOST,
        "retired node 2 as lost. Empty its data directory",
    )
    .await;
    assert_eq!(storage_revision(&lost), Some(STORAGE_REVISION_PENDING));

    harness
        .restart_node_from_clean_slate(LOST)
        .expect("return the lost voter on an empty disk");
    wait_for_proven_storage(&lost).await;
    assert!(
        harness
            .node(SURVIVOR)
            .stdout_contains("Node 0 lifts the retirement of node 2")
    );
}

/// Create a one-partition topic while only the nodes in `builders` can create
/// partition directories, so no other node initializes the partition.
async fn create_partition_on(harness: &TestHarness, builders: &[usize]) -> Vec<PathBuf> {
    let streams_dirs: Vec<PathBuf> = (0..harness.cluster_size())
        .filter(|node| !builders.contains(node))
        .map(|node| harness.node(node).data_path().join("streams"))
        .collect();
    for directory in &streams_dirs {
        fs::create_dir_all(directory).expect("create the streams directory");
        fs::set_permissions(directory, fs::Permissions::from_mode(READ_ONLY_DIRECTORY))
            .expect("deny partition directories");
        let probe = directory.join("write-probe");
        let error = fs::create_dir(&probe)
            .expect_err("this test needs a user that cannot write a read-only directory");
        assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied);
    }
    let client = harness.tcp_root_client().await.expect("root client");
    let stream_name = Identifier::named(STREAM_NAME).expect("stream name");
    client
        .create_stream(STREAM_NAME, &StreamCreateOptions::default())
        .await
        .expect("create the stream");
    client
        .create_topic(
            &stream_name,
            TOPIC_NAME,
            &TopicCreateOptions {
                partitions_count: Some(1),
                durability: Durability::Persisted,
                ..TopicCreateOptions::default()
            },
        )
        .await
        .expect("create the topic");
    streams_dirs
}

async fn wait_for_builders(harness: &TestHarness, builders: &[usize]) {
    wait_until(
        || {
            builders.iter().all(|&node| {
                let records = harness
                    .node(node)
                    .data_path()
                    .join("partition-initialization");
                fs::read_dir(records).is_ok_and(|mut entries| {
                    entries.any(|entry| {
                        entry.is_ok_and(|entry| entry.path().join("created.revision").is_file())
                    })
                })
            })
        },
        CONVERGE_TIMEOUT,
        "a builder never recorded that it built the partition",
    )
    .await;
}

/// The history mark of the only partition on a node that built it.
fn history_mark(data_path: &Path) -> PathBuf {
    fs::read_dir(data_path.join("partition-initialization"))
        .expect("list the initialization records")
        .map(|entry| entry.expect("read a record").path().join("history.pending"))
        .find(|mark| mark.is_file())
        .expect("the unbuilt copy holds a mark")
}

/// The server retries to clear a mark in a read-only directory.
fn set_marks_mode(marks: &[PathBuf], mode: u32) {
    for mark in marks {
        let directory = mark.parent().expect("a mark has a directory");
        fs::set_permissions(directory, fs::Permissions::from_mode(mode))
            .expect("change the mode of the record directory");
    }
}

async fn restart_voters(harness: &mut TestHarness, streams_dirs: &[PathBuf], wiped: Option<usize>) {
    harness.stop_all_at_once().await.expect("stop every voter");
    for directory in streams_dirs {
        fs::set_permissions(directory, fs::Permissions::from_mode(WRITABLE_DIRECTORY))
            .expect("allow partition directories");
    }
    if let Some(node) = wiped {
        fs::remove_dir_all(harness.node(node).data_path()).expect("wipe the stopped voter");
    }
    let voters: Vec<_> = (0..harness.cluster_size()).collect();
    harness
        .start_nodes(&voters)
        .await
        .expect("restart every voter");
}

async fn assert_takes_writes(harness: &TestHarness) {
    let client = harness.tcp_root_client().await.expect("root client");
    let stream_name = Identifier::named(STREAM_NAME).expect("stream name");
    let topic_name = Identifier::named(TOPIC_NAME).expect("topic name");
    let deadline = Instant::now() + CONVERGE_TIMEOUT;
    loop {
        let mut messages = vec![
            IggyMessage::builder()
                .payload("after-the-restart".to_owned().into())
                .build()
                .expect("build the message"),
        ];
        let sent = tokio::time::timeout_at(
            deadline,
            client.send_messages(
                &stream_name,
                &topic_name,
                &Partitioning::partition_id(PARTITION_ID),
                &mut messages,
            ),
        )
        .await;
        let committed = match &sent {
            Ok(Ok(_)) => true,
            Ok(Err(IggyError::OperationUncertain(op) | IggyError::LaneBlocked(op))) => client
                .resolve_operation(*op, deadline.into_std())
                .await
                .is_ok(),
            _ => false,
        };
        if committed {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the partition took no write within {CONVERGE_TIMEOUT:?} of the restart, last \
             outcome {sent:?}"
        );
        sleep(POLL_INTERVAL).await;
    }
}

fn partition_path(data_path: &Path, stream_id: u32, topic_id: u32) -> PathBuf {
    data_path
        .join("streams")
        .join(stream_id.to_string())
        .join("topics")
        .join(topic_id.to_string())
        .join("partitions")
        .join(PARTITION_ID.to_string())
}

/// Poll until the current boot of `node` logged `needle`.
async fn wait_for_log_of_this_boot(harness: &TestHarness, node: usize, needle: &str) {
    wait_until(
        || {
            harness
                .node(node)
                .stdout_plain()
                .rsplit_once("The disk of this node has storage incarnation")
                .is_some_and(|(_, boot)| boot.contains(needle))
        },
        BOOT_TIMEOUT,
        &format!("node {node} did not log {needle:?}"),
    )
    .await;
}

async fn wait_until(condition: impl Fn() -> bool, budget: Duration, failure: &str) {
    let deadline = Instant::now() + budget;
    while !condition() {
        assert!(Instant::now() < deadline, "{failure} within {budget:?}");
        sleep(POLL_INTERVAL).await;
    }
}
