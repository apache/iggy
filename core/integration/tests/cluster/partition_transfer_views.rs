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

//! Partition state transfer across view changes: a replica whose transfer
//! failed against one primary must rejoin the group the next primary leads.

use std::collections::HashMap;
use std::mem::offset_of;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use iggy::prelude::*;
use iggy_binary_protocol::Command;
use iggy_binary_protocol::consensus::{GenericHeader, PrepareOkHeader};
use iggy_binary_protocol::namespace::METADATA_GROUP;
use integration::harness::{TestHarness, TestServerConfig, disk, resolve_config_paths};
use serial_test::parallel;
use tokio::time::{Instant, sleep, timeout};

const STREAM_NAME: &str = "transfer-views-stream";
const TOPIC_NAME: &str = "transfer-views-topic";
/// Partition ids are 0-based (`CreateTopic` assigns them from 0).
const PARTITION_ID: u32 = 0;
const LAGGING_NODE: usize = 2;
/// Sends committed while the lagging node is cut off: more than the evicted
/// ring (capacity 64) holds, so its repair after the heal converts to a
/// transfer.
const ISOLATED_SENDS: u32 = 100;
const REARM_MARKER: &str = "partition transfer did not land; scheduling a re-arm";
const FETCHING_MARKER: &str = "from=AwaitingTarget to=Fetching";
const INSTALL_MARKER: &str = "partition state transfer installed";
const IGNORED_START_VIEW_MARKER: &str = "ignoring StartView that omits known committed entries";
const PRIMARY_ELECTED_MARKER: &str = "sim_event=\"PrimaryElected\" plane=\"partitions\"";
/// The namespace of the only partition, as the shard logs it.
const PARTITION_NAMESPACE: &str = "namespace_raw=0 ";
const MARKER_POLL: Duration = Duration::from_millis(100);
const SEND_POLL: Duration = Duration::from_millis(200);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const SEND_TIMEOUT: Duration = Duration::from_secs(10);
/// Covers the failed pulls the specs wait for, each backoff included.
const SETUP_BUDGET: Duration = Duration::from_secs(120);
const COMMAND: usize = offset_of!(GenericHeader, command);
const SENDER: usize = offset_of!(GenericHeader, replica);
const ACK_GROUP: usize = offset_of!(PrepareOkHeader, group);

/// Charged transfer failures before the primary dies. The seventh schedules a
/// re-arm 128 retry intervals out: 25.6 s at the 200 ms interval below, well
/// past the election.
const FAILED_PULLS: u64 = 7;
/// Election after the primary dies (5 s heartbeat timeout plus the view
/// change) and one transfer from the new primary, with room to spare. A
/// re-arm that keeps the old backoff takes about 25 s.
const FAILOVER_BUDGET: Duration = Duration::from_secs(15);
/// Long enough for both concurrent prepares to reach node 1.
const ACK_HOLD: Duration = Duration::from_secs(1);
/// The election, the stall of the pull from the dead primary and the
/// retransmits of the new primary, with room to spare.
const STALL_BUDGET: Duration = Duration::from_secs(60);
/// The recovery of the restarted pair, its election and one transfer of a
/// small partition, with room to spare.
const IDLE_INSTALL_BUDGET: Duration = Duration::from_secs(60);

/// A replica whose transfers failed against the old primary must not keep the
/// backoff those failures earned once a live primary takes over.
///
/// Node 2 falls past the evicted ring, so its repair converts to a transfer
/// from node 0. Every chunk is dropped, so each pull stalls and doubles the
/// re-arm backoff. Node 0 then dies and node 1 leads the next view. Node 2
/// must transfer from node 1 at once: a write needs its acknowledgement, as
/// only two of three replicas are left.
#[tokio::test(flavor = "multi_thread")]
#[parallel]
async fn given_transfers_that_failed_against_a_dead_primary_when_a_new_primary_takes_over_should_commit_without_waiting_out_the_backoff()
 {
    let chunks_held = Arc::new(AtomicBool::new(false));
    let held = Arc::clone(&chunks_held);
    let mut harness = relayed_cluster(
        3,
        &[
            ("cluster.repair_retry_interval", "200ms"),
            ("cluster.commit_idle_heartbeat_timeout", "5s"),
        ],
        move |frame| !held.load(Ordering::Acquire) || frame[COMMAND] != Command::StateChunk as u8,
    );
    harness.start().await.expect("start the cluster");
    let client = harness
        .root_client_for_node(0)
        .await
        .expect("connect a root client to node 0");
    seed_topic(&client, None, Durability::Persisted).await;
    produce(&client, 0..10).await;

    harness.isolate_node(LAGGING_NODE).expect("cut node 2 off");
    produce(&client, 10..10 + ISOLATED_SENDS).await;
    chunks_held.store(true, Ordering::Release);
    harness.heal_node(LAGGING_NODE).expect("heal node 2");

    let rearm = await_rearm(&harness, LAGGING_NODE, FAILED_PULLS).await;
    harness.kill_node(0).expect("kill the primary");
    chunks_held.store(false, Ordering::Release);
    drop(client);
    let killed_at = Instant::now();

    let acked_after = first_acked_send(&harness, 1, SETUP_BUDGET).await;
    let elapsed = acked_after.duration_since(killed_at);
    assert!(
        elapsed < FAILOVER_BUDGET,
        "the first write after the failover took {elapsed:?}, over {FAILOVER_BUDGET:?}; node 2 \
         kept the backoff of its failed pulls: {rearm}"
    );
}

/// A replica elected while its transfer from the dead primary is still open
/// must drop the transfer and start its view from the replica that holds the
/// ops. Only a settled primary serves a transfer, and an open transfer drops
/// every repaired prepare.
///
/// Node 0 keeps a repair ring of one entry, so node 1, cut off while 20 ops
/// commit, converts its repair to a transfer from node 0. Every chunk is
/// dropped, so the transfer stays open. Node 0 then dies, and node 1 is the
/// primary-elect of view 1. Node 2 holds every op node 1 lacks in its ring.
#[tokio::test(flavor = "multi_thread")]
#[parallel]
async fn given_an_open_transfer_from_a_dead_primary_when_the_lagging_replica_is_elected_should_start_its_view()
 {
    const ELECTED_NODE: usize = 1;
    let chunks_held = Arc::new(AtomicBool::new(false));
    let held = Arc::clone(&chunks_held);
    let mut harness = relayed_cluster(
        3,
        &[
            // The stall budget of the open transfer, six retry intervals,
            // must outlast the election.
            ("cluster.repair_retry_interval", "3s"),
            ("cluster.commit_idle_heartbeat_timeout", "5s"),
        ],
        move |frame| !held.load(Ordering::Acquire) || frame[COMMAND] != Command::StateChunk as u8,
    );
    let short_ring = resolve_config_paths(&HashMap::from([(
        "partition.evicted_ring_capacity".to_owned(),
        "1".to_owned(),
    )]))
    .expect("valid server config paths");
    for (key, value) in short_ring {
        harness.node_mut(0).add_env(key, value);
    }
    harness.start().await.expect("start the cluster");
    let client = harness
        .root_client_for_node(0)
        .await
        .expect("connect a root client to node 0");
    seed_topic(&client, None, Durability::Persisted).await;
    produce(&client, 0..10).await;

    harness.isolate_node(ELECTED_NODE).expect("cut node 1 off");
    produce(&client, 10..30).await;
    chunks_held.store(true, Ordering::Release);
    harness.heal_node(ELECTED_NODE).expect("heal node 1");
    await_line(&harness, ELECTED_NODE, |line| {
        line.contains(FETCHING_MARKER) && line.contains(PARTITION_NAMESPACE)
    })
    .await;

    let elected_before =
        [ELECTED_NODE, 2].map(|node| partition_primary_views(&harness, node).len());
    harness.kill_node(0).expect("kill the primary");
    drop(client);

    let (node, view) = first_started_view(&harness, &[ELECTED_NODE, 2], elected_before).await;
    assert_eq!(
        (node, view),
        (ELECTED_NODE, 1),
        "node {node} started view {view}: node 1, elected for view 1, did not start it"
    );
    first_acked_send(&harness, ELECTED_NODE, SETUP_BUDGET).await;
}

/// A primary-elect whose first merged-log source compacted the window must
/// ask the next source, which still holds it, and start its view.
///
/// Five nodes. Node 2 keeps a repair ring of one entry. Node 1 is cut off
/// while 20 ops commit, then nodes 0 and 4 die and node 1 returns. Node 1 is
/// the primary-elect of view 1 and names nodes 2 and 3 as its sources, node 2
/// first. Node 2 refuses the range, and node 3 still holds it in its ring.
#[tokio::test(flavor = "multi_thread")]
#[parallel]
async fn given_a_merged_log_source_that_compacted_the_window_when_the_primary_elect_repairs_should_ask_the_next_source()
 {
    const NODES: usize = 5;
    const ELECTED_NODE: usize = 1;
    const SURVIVORS: [usize; 3] = [ELECTED_NODE, 2, 3];
    let mut harness = relayed_cluster(
        NODES,
        &[("cluster.commit_idle_heartbeat_timeout", "5s")],
        |_| true,
    );
    let short_ring = resolve_config_paths(&HashMap::from([(
        "partition.evicted_ring_capacity".to_owned(),
        "1".to_owned(),
    )]))
    .expect("valid server config paths");
    for (key, value) in short_ring {
        harness.node_mut(2).add_env(key, value);
    }
    harness.start().await.expect("start the cluster");
    let client = harness
        .root_client_for_node(0)
        .await
        .expect("connect a root client to node 0");
    seed_topic(
        &client,
        Some(u32::try_from(NODES).expect("node count")),
        Durability::Persisted,
    )
    .await;
    produce(&client, 0..10).await;

    harness.isolate_node(ELECTED_NODE).expect("cut node 1 off");
    produce(&client, 10..30).await;
    drop(client);
    let elected_before = SURVIVORS.map(|node| partition_primary_views(&harness, node).len());
    harness.kill_node(0).expect("kill the primary");
    harness.kill_node(4).expect("kill node 4");
    harness.heal_node(ELECTED_NODE).expect("heal node 1");

    let (node, view) = first_started_view(&harness, &SURVIVORS, elected_before).await;
    assert_eq!(
        (node, view),
        (ELECTED_NODE, 1),
        "node {node} started view {view}: node 1, elected for view 1, did not start it"
    );
    first_acked_send(&harness, ELECTED_NODE, SETUP_BUDGET).await;
}

/// A backup whose transfer ended without an install after it adopted a view
/// must prove the view log, so that it acknowledges the ops the new primary
/// retransmits.
///
/// Node 2 is cut off while two sends run at once. The acknowledgements of node
/// 1 are held until both prepares left node 0, and the heartbeats of node 0 are
/// held until node 1 is cut off, so node 1 journals both ops but never learns
/// that they committed. Node 0 keeps a repair ring of one entry, so node 2
/// converts its repair to a transfer from node 0, which then dies. Node 1 leads
/// view 1 and node 2 adopts it while its pull is open. Without node 0, every
/// write needs the acknowledgement of node 2.
#[tokio::test(flavor = "multi_thread")]
#[parallel]
async fn given_a_transfer_that_ended_without_an_install_after_a_view_change_when_the_new_primary_retransmits_should_commit()
 {
    const NEW_PRIMARY: usize = 1;
    let holds = Arc::new(FrameHolds::default());
    let filter_holds = Arc::clone(&holds);
    let mut harness = relayed_cluster(
        3,
        &[("cluster.commit_idle_heartbeat_timeout", "5s")],
        move |frame| filter_holds.admits(frame),
    );
    let short_ring = resolve_config_paths(&HashMap::from([(
        "partition.evicted_ring_capacity".to_owned(),
        "1".to_owned(),
    )]))
    .expect("valid server config paths");
    for (key, value) in short_ring {
        harness.node_mut(0).add_env(key, value);
    }
    harness.start().await.expect("start the cluster");
    let client = harness
        .root_client_for_node(0)
        .await
        .expect("connect a root client to node 0");
    let second = harness
        .root_client_for_node(0)
        .await
        .expect("connect a second root client to node 0");
    seed_topic(&client, None, Durability::Persisted).await;
    produce(&client, 0..10).await;

    harness.isolate_node(LAGGING_NODE).expect("cut node 2 off");
    holds.acks.store(true, Ordering::Release);
    holds.commits.store(true, Ordering::Release);
    let release_acks = async {
        sleep(ACK_HOLD).await;
        holds.acks.store(false, Ordering::Release);
    };
    let ((first_sent, second_sent), ()) = tokio::join!(
        async {
            tokio::join!(
                send_one(&client, "concurrent-0"),
                send_one(&second, "concurrent-1")
            )
        },
        release_acks
    );
    first_sent.expect("first concurrent send");
    second_sent.expect("second concurrent send");
    harness.isolate_node(NEW_PRIMARY).expect("cut node 1 off");
    holds.commits.store(false, Ordering::Release);
    holds.chunks.store(true, Ordering::Release);
    harness.heal_node(LAGGING_NODE).expect("heal node 2");
    await_line(&harness, LAGGING_NODE, |line| {
        line.contains(FETCHING_MARKER) && line.contains(PARTITION_NAMESPACE)
    })
    .await;

    harness.kill_node(0).expect("kill the primary");
    holds.chunks.store(false, Ordering::Release);
    harness.heal_node(NEW_PRIMARY).expect("heal node 1");
    drop(client);
    drop(second);
    first_acked_send(&harness, NEW_PRIMARY, STALL_BUDGET).await;
}

/// A copy that lost its partition files and heard of commits the group then
/// lost must join the view the others start, and install a copy from it while
/// the group stays idle.
///
/// Node 2 returns without its partition directory and adopts view 0 at op 9,
/// whose last three ops no WAL has published yet. Every chunk is dropped, so
/// its transfer stays open. Nodes 0 and 1 then lose power, recover through op
/// 6 and start the next view there.
#[tokio::test(flavor = "multi_thread")]
#[parallel]
async fn given_a_copy_without_files_that_heard_of_lost_commits_when_the_group_stays_idle_should_install_from_the_next_view()
 {
    const WIPED_NODE: usize = 2;
    const PUBLISHED_SENDS: u32 = 5;
    const SENDS: u32 = 8;
    let chunks_held = Arc::new(AtomicBool::new(false));
    let held = Arc::clone(&chunks_held);
    let mut harness = relayed_cluster(
        3,
        &[("cluster.commit_idle_heartbeat_timeout", "5s")],
        move |frame| !held.load(Ordering::Acquire) || frame[COMMAND] != Command::StateChunk as u8,
    );
    harness.start().await.expect("start the cluster");
    let client = harness
        .root_client_for_node(0)
        .await
        .expect("connect a root client to node 0");
    seed_topic(&client, None, Durability::Replicated).await;
    produce(&client, 0..PUBLISHED_SENDS).await;
    // A durable op publishes the WAL frontier, the sends after it stay above.
    client
        .store_consumer_offset(
            &Consumer::new(Identifier::numeric(1).expect("consumer identifier")),
            &Identifier::named(STREAM_NAME).expect("stream identifier"),
            &Identifier::named(TOPIC_NAME).expect("topic identifier"),
            Some(PARTITION_ID),
            u64::from(PUBLISHED_SENDS - 1),
        )
        .await
        .expect("store a durable consumer offset");
    produce(&client, PUBLISHED_SENDS..SENDS).await;
    let partition_directory = partition_directory(&client).await;
    drop(client);
    sleep(Duration::from_secs(1)).await;

    harness.stop_node(WIPED_NODE).expect("stop node 2");
    std::fs::remove_dir_all(
        harness
            .node(WIPED_NODE)
            .data_path()
            .join(&partition_directory),
    )
    .expect("remove the partition directory of node 2");
    chunks_held.store(true, Ordering::Release);
    harness.restart_node(WIPED_NODE).expect("restart node 2");
    await_line(&harness, WIPED_NODE, |line| {
        line.contains(FETCHING_MARKER) && line.contains(PARTITION_NAMESPACE)
    })
    .await;

    for node in [0, 1] {
        harness.kill_node(node).expect("kill a holder");
    }
    for node in [0, 1] {
        let data_path = harness.node(node).data_path();
        let frontier = disk::read_partition_wal_frontier(&data_path);
        assert!(
            frontier.is_some_and(|frontier| frontier < u64::from(SENDS)),
            "node {node} published its WAL through every send, frontier {frontier:?}"
        );
        disk::drop_unpublished_partition_wal_tail(&data_path).expect("cut the unpublished tail");
    }
    chunks_held.store(false, Ordering::Release);
    let installs_before = harness.node(WIPED_NODE).stdout_occurrences(INSTALL_MARKER);
    for node in [0, 1] {
        harness.restart_node(node).expect("restart a holder");
    }

    let deadline = Instant::now() + IDLE_INSTALL_BUDGET;
    while harness.node(WIPED_NODE).stdout_occurrences(INSTALL_MARKER) == installs_before {
        assert!(
            Instant::now() < deadline,
            "node 2 installed no copy within {IDLE_INSTALL_BUDGET:?} of the restarts; it ignored \
             {} StartView messages below its known commit",
            harness
                .node(WIPED_NODE)
                .stdout_occurrences(IGNORED_START_VIEW_MARKER)
        );
        sleep(MARKER_POLL).await;
    }
    harness.kill_node(0).expect("kill node 0");
    first_acked_send(&harness, 1, SETUP_BUDGET).await;
}

/// A cluster of `nodes` with relayed replica links that forward only the
/// frames `filter` admits.
fn relayed_cluster(
    nodes: usize,
    overrides: &[(&str, &str)],
    filter: impl Fn(&[u8]) -> bool + Send + Sync + 'static,
) -> TestHarness {
    let mut paths = HashMap::from([
        ("sharding.cpu_allocation".to_owned(), "0..1".to_owned()),
        (
            "partition.evicted_ring_capacity".to_owned(),
            "64".to_owned(),
        ),
    ]);
    paths.extend(
        overrides
            .iter()
            .map(|(path, value)| ((*path).to_owned(), (*value).to_owned())),
    );
    let extra_envs = resolve_config_paths(&paths).expect("valid server config paths");
    TestHarness::builder()
        .server(TestServerConfig::builder().extra_envs(extra_envs).build())
        .cluster_nodes(nodes)
        .filter_peer_frames(filter)
        .build()
        .expect("build the harness")
}

/// Frames the relays hold back while a flag is set.
#[derive(Default)]
struct FrameHolds {
    /// Every state transfer chunk.
    chunks: AtomicBool,
    /// The partition acknowledgements of node 1.
    acks: AtomicBool,
    /// Every heartbeat of node 0.
    commits: AtomicBool,
}

impl FrameHolds {
    fn admits(&self, frame: &[u8]) -> bool {
        let command = frame[COMMAND];
        let sender = frame[SENDER];
        if command == Command::StateChunk as u8 {
            return !self.chunks.load(Ordering::Acquire);
        }
        if command == Command::Commit as u8 && sender == 0 {
            return !self.commits.load(Ordering::Acquire);
        }
        if command == Command::PrepareOk as u8 && sender == 1 {
            let group = u64::from_le_bytes(
                frame[ACK_GROUP..ACK_GROUP + 8]
                    .try_into()
                    .expect("PrepareOk group"),
            );
            return group == METADATA_GROUP || !self.acks.load(Ordering::Acquire);
        }
        true
    }
}

/// `messages_required_to_save = 1` flushes and ring-evicts each commit, which
/// moves the repair window past a replica that misses more than 64 ops.
async fn seed_topic(client: &IggyClient, replication_factor: Option<u32>, durability: Durability) {
    client
        .create_stream(STREAM_NAME, &StreamCreateOptions::default())
        .await
        .expect("create stream");
    client
        .create_topic(
            &Identifier::named(STREAM_NAME).expect("stream identifier"),
            TOPIC_NAME,
            &TopicCreateOptions {
                partitions_count: Some(1),
                message_expiry: Some(IggyExpiry::NeverExpire),
                messages_required_to_save: Some(1),
                durability,
                consumer_offset_durability: Durability::Persisted,
                replication_factor,
                ..TopicCreateOptions::default()
            },
        )
        .await
        .expect("create topic with one partition");
}

/// The directory of the only partition, relative to a node's data path.
async fn partition_directory(client: &IggyClient) -> PathBuf {
    let stream = client
        .get_stream(&Identifier::named(STREAM_NAME).expect("stream identifier"))
        .await
        .expect("read the stream")
        .expect("the stream exists");
    let topic = client
        .get_topic(
            &Identifier::named(STREAM_NAME).expect("stream identifier"),
            &Identifier::named(TOPIC_NAME).expect("topic identifier"),
        )
        .await
        .expect("read the topic")
        .expect("the topic exists");
    PathBuf::from(format!(
        "streams/{}/topics/{}/partitions/{PARTITION_ID}",
        stream.id, topic.id
    ))
}

/// One message per send, so each send is one op.
async fn produce(client: &IggyClient, sequences: std::ops::Range<u32>) {
    for sequence in sequences {
        send_one(client, &format!("message-{sequence}"))
            .await
            .expect("send message");
    }
}

async fn send_one(client: &IggyClient, payload: &str) -> Result<SendMessagesResponse, IggyError> {
    let mut messages = vec![IggyMessage::from_str(payload).expect("message")];
    client
        .send_messages(
            &Identifier::named(STREAM_NAME).expect("stream identifier"),
            &Identifier::named(TOPIC_NAME).expect("topic identifier"),
            &Partitioning::partition_id(PARTITION_ID),
            &mut messages,
        )
        .await
}

/// The first re-arm line on `node` that counts at least `failures` charged
/// transfer failures.
async fn await_rearm(harness: &TestHarness, node: usize, failures: u64) -> String {
    let deadline = Instant::now() + SETUP_BUDGET;
    loop {
        if let Some(line) =
            harness.node(node).stdout_plain().lines().find(|line| {
                line.contains(REARM_MARKER) && logged_number(line, "failures") >= failures
            })
        {
            return line.to_owned();
        }
        assert!(
            Instant::now() < deadline,
            "node {node} did not reach {failures} failed transfers within {SETUP_BUDGET:?}"
        );
        sleep(MARKER_POLL).await;
    }
}

/// Send through `node` until a send is acknowledged, and return when it was.
///
/// Each attempt uses a new client: a send that timed out can leave its
/// session waiting for the reply, and every later send on it queues behind.
async fn first_acked_send(harness: &TestHarness, node: usize, budget: Duration) -> Instant {
    let deadline = Instant::now() + budget;
    let mut sequence = 0_u32;
    loop {
        if let Ok(builder) = harness.node(node).tcp_client()
            && let Ok(Ok(client)) =
                timeout(CONNECT_TIMEOUT, builder.with_root_login().connect()).await
        {
            let payload = format!("after-failover-{sequence}");
            sequence += 1;
            if let Ok(Ok(_)) = timeout(SEND_TIMEOUT, send_one(&client, &payload)).await {
                return Instant::now();
            }
        }
        assert!(
            Instant::now() < deadline,
            "no send through node {node} was acknowledged within {budget:?}"
        );
        sleep(SEND_POLL).await;
    }
}

/// The partition views that `node` started as primary, in log order.
fn partition_primary_views(harness: &TestHarness, node: usize) -> Vec<u64> {
    harness
        .node(node)
        .stdout_plain()
        .lines()
        .filter(|line| line.contains(PRIMARY_ELECTED_MARKER))
        .map(|line| logged_number(line, "view"))
        .collect()
}

/// The first partition view that one of `nodes` started as primary past the
/// counts in `before`, with the node that started it.
async fn first_started_view<const N: usize>(
    harness: &TestHarness,
    nodes: &[usize; N],
    before: [usize; N],
) -> (usize, u64) {
    let deadline = Instant::now() + SETUP_BUDGET;
    loop {
        if let Some(started) = nodes.iter().zip(before).find_map(|(&node, before)| {
            partition_primary_views(harness, node)
                .get(before)
                .map(|view| (node, *view))
        }) {
            return started;
        }
        assert!(
            Instant::now() < deadline,
            "none of nodes {nodes:?} started a partition view within {SETUP_BUDGET:?}"
        );
        sleep(MARKER_POLL).await;
    }
}

async fn await_line(harness: &TestHarness, node: usize, matches: impl Fn(&str) -> bool) {
    let deadline = Instant::now() + SETUP_BUDGET;
    while !harness.node(node).stdout_plain().lines().any(&matches) {
        assert!(
            Instant::now() < deadline,
            "node {node} did not log the awaited line within {SETUP_BUDGET:?}"
        );
        sleep(MARKER_POLL).await;
    }
}

fn logged_number(line: &str, field: &str) -> u64 {
    let label = format!(" {field}=");
    line.find(&label)
        .and_then(|start| {
            line[start + label.len()..]
                .split(|character: char| !character.is_ascii_digit())
                .next()
        })
        .and_then(|digits| digits.parse().ok())
        .unwrap_or(0)
}
