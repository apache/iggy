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

//! Partition-plane view durability across a real view change and process restarts,
//! over the per-partition `PingPongSuperblock` path.
//!
//! The partition-plane sibling of `cluster_view_durability_vsr`: every partition
//! consensus group now records its `(view, log_view)` in a superblock inside its own
//! partition directory, and every view-scoped send for that group is gated on the
//! record being durable. This drives a genuine partition view change, crashing the
//! view-0 primary so the survivors elect a new one, then proves the elected view is
//! durable on the PARTITION group's own record: it lands in a survivor's on-disk
//! `VsrState` as `view` / `log_view >= 1` and survives that survivor's own process
//! restart. Messages committed before the crash still poll back at the end, so the
//! partition data path rides along.
//!
//! vsr-only: partition consensus groups and their superblocks exist only on
//! `iggy-server`.

use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::time::{Duration, Instant};

use consensus::VsrState;
use iggy::prelude::*;
use integration::harness::{TestBinary, TestHarness};
use integration::iggy_harness;
use journal::superblock::{SLOT_FILE_NAMES, SuperblockContents, decode_slots};
use tokio::time::sleep;

const STREAM_NAME: &str = "partition-view-durability-stream";
const TOPIC_NAME: &str = "partition-view-durability-topic";
/// Partition ids are 0-based (CreateTopic assigns them from 0).
const PARTITION_ID: u32 = 0;
const MESSAGES_COUNT: u32 = 10;

/// A view change plus a rejoin is not instant (primary timeout, SVC, DVC, StartView,
/// then the restarted node's probe and repair), and CI runners are slow. 60s bounds
/// the worst case without hanging the suite.
const CONVERGE_TIMEOUT: Duration = Duration::from_secs(60);
/// Boot line reporting the `(view, log_view)` a consensus group restored from
/// its superblock: the recovered replica's own account of what it read back.
/// One line per group since the unified restore constructor, so the parser
/// filters the metadata group's line out by its `group` field. Partition
/// groups log it at `debug`, hence the `logging.level` override below.
const RESTORED_VIEW_MARKER: &str = "restored group view from its superblock";
/// Logged once a restarted replica counts toward the partition's quorum again.
const PARTITION_RECOVERED_MARKER: &str = "Partition 0 of topic 0 in stream 0 left storage recovery";
const POLL_INTERVAL: Duration = Duration::from_millis(250);

#[iggy_harness(
    cluster_nodes = 3,
    server(sharding.cpu_allocation = "0..1", logging.level = "info,consensus=debug")
)]
async fn given_advanced_partition_view_when_survivor_restarts_should_recover_view_from_superblock(
    harness: &mut TestHarness,
) {
    // Baseline: node 0 is the view-0 primary of every group (its replica id is 0).
    // Commit a topic with ONE partition and a batch of messages through it, so
    // exactly one partition consensus group exists and holds committed state.
    let client = harness
        .root_client_for_node(0)
        .await
        .expect("connect a root client to the node");
    client
        .create_stream(STREAM_NAME, &StreamCreateOptions::default())
        .await
        .expect("create stream on the view-0 primary");
    let stream_id = Identifier::named(STREAM_NAME).expect("stream identifier");
    client
        .create_topic(
            &stream_id,
            TOPIC_NAME,
            &TopicCreateOptions {
                partitions_count: Some(1),
                message_expiry: Some(IggyExpiry::NeverExpire),
                ..TopicCreateOptions::default()
            },
        )
        .await
        .expect("create topic with one partition");
    let topic_id = Identifier::named(TOPIC_NAME).expect("topic identifier");
    let mut messages: Vec<IggyMessage> = (0..MESSAGES_COUNT)
        .map(|sequence| IggyMessage::from_str(&format!("message-{sequence}")).expect("message"))
        .collect();
    client
        .send_messages(
            &stream_id,
            &topic_id,
            &Partitioning::partition_id(PARTITION_ID),
            &mut messages,
        )
        .await
        .expect("send messages through the view-0 partition primary");
    assert_eq!(
        poll_all(&client).await.expect("poll on the view-0 primary"),
        MESSAGES_COUNT,
        "the pre-crash batch must commit before the view change"
    );
    drop(client);
    // Let the committed prepares settle on the survivors before the primary dies.
    sleep(Duration::from_secs(1)).await;

    // Force a partition view change: crash the view-0 primary. The survivors'
    // primary timeout trips, they run SVC/DVC for the partition group and elect a
    // new primary at view >= 1, each persisting the advanced view through the
    // per-partition superblock gate before it casts a view-scoped vote.
    harness
        .node_mut(0)
        .stop()
        .expect("crash the view-0 primary (node 0)");

    // Wait for the advanced PARTITION view to become durable on a survivor's own
    // disk. Node 2 has to take part in the election (quorum needs both survivors),
    // so its partition superblock must reach log_view >= 1. Reading the durable
    // record directly is the race-free signal, and `log_view >= 1` (not bare
    // `view >= 1`) is the settled form: the gate persists `view` the moment a
    // replica advances it to vote, before it adopts the new primary's log.
    let view_before = wait_for_advanced_partition_view(harness, 2).await;

    // Bring the crashed primary back so it rejoins from its own disk: partition
    // recovery opens the superblock, restores its recorded view, and the boot
    // probe adopts the cluster's advanced view from there.
    harness
        .node_mut(0)
        .start()
        .expect("restart the crashed primary (node 0)");
    let rejoined = wait_for_advanced_partition_view(harness, 0).await;
    assert!(
        rejoined.view >= view_before.view,
        "the rejoined replica must adopt the advanced partition view (>= {}), not \
         resume the stale view 0, got {rejoined:?}",
        view_before.view
    );
    // The survivor restart below keeps a live quorum only once node 0 counts again.
    let deadline = Instant::now() + CONVERGE_TIMEOUT;
    while !harness.node(0).stdout_contains(PARTITION_RECOVERED_MARKER) {
        assert!(
            Instant::now() < deadline,
            "node 0 did not leave partition storage recovery within {CONVERGE_TIMEOUT:?}"
        );
        sleep(POLL_INTERVAL).await;
    }

    // Restart the survivor that advanced its view. It drops all in-memory
    // consensus state and must recover the advanced partition view from its own
    // superblock, not reset to a fresh 0.
    harness
        .node_mut(2)
        .stop()
        .expect("stop the survivor (node 2)");
    harness
        .node_mut(2)
        .start()
        .expect("restart the survivor (node 2)");

    // NODE 2 specifically must serve the pre-crash batch: the helper returns on
    // the first node that answers, and nodes 0 and 1 were not restarted, so
    // asking the whole set would never contact the node under test.
    wait_until_partition_serves(harness, &[2]).await;

    // The recovered replica's own BEHAVIOR, not the file's contents: the
    // superblock is read only at boot and written only when the persist gate
    // fires, so re-reading node 2's own record here would return the
    // pre-restart bytes even if recovery were broken and node 2 came back at
    // view 0. Node 2's boot line reports the view it actually restored.
    //
    // The expectation is read from NODE 1, which was never restarted: comparing
    // node 2's restored view against node 2's own file would be `x >= x` and
    // would pass with the restore path deleted.
    let expected = read_partition_superblock_state(&harness.node(1).data_path())
        .expect("the survivor that never restarted holds the cluster's recorded view");
    let restored = restored_partition_view(harness, 2)
        .expect("node 2 must log the partition view it restored from its superblock");
    assert!(
        restored.0 >= expected.view && restored.1 >= expected.log_view,
        "node 2 restored (view {}, log_view {}) but the untouched survivor's record is \
         {expected:?}; a replica that resumes below the view it already acted in can \
         re-enter it",
        restored.0,
        restored.1
    );
}

/// `(view, log_view)` the node reports restoring at boot, parsed out of the
/// structured fields of its restore line. `None` while the line is absent.
///
/// Reads the node's OWN log file as well as the harness stdout capture: under
/// `IGGY_TEST_VERBOSE` the child inherits stdout and the capture is empty, and
/// an oracle that silently skips in the mode someone debugging this would run
/// is not an oracle.
fn restored_partition_view(harness: &TestHarness, node: usize) -> Option<(u32, u32)> {
    let mut log = harness.node(node).stdout_plain();
    let own_logs = harness.node(node).data_path().join("logs");
    if let Ok(entries) = std::fs::read_dir(own_logs) {
        for entry in entries.flatten() {
            if let Ok(contents) = std::fs::read_to_string(entry.path()) {
                log.push_str(&contents);
            }
        }
    }
    log.lines()
        .filter(|line| line.contains(RESTORED_VIEW_MARKER))
        // The metadata group logs the same restore line; its view advances
        // independently of the partition group under test, so folding it into
        // the max would let a metadata view change satisfy a partition assert.
        .filter(|line| {
            field(line, " group=") != Some(iggy_binary_protocol::namespace::METADATA_GROUP)
        })
        .filter_map(|line| {
            // Leading space so the `view` key cannot match inside `log_view`.
            let view = u32::try_from(field(line, " view=")?).ok()?;
            let log_view = u32::try_from(field(line, " log_view=")?).ok()?;
            Some((view, log_view))
        })
        .max()
}

/// Value of a space-prefixed `key=<u64>` tracing field.
fn field(line: &str, key: &str) -> Option<u64> {
    let start = line.find(key)? + key.len();
    line[start..]
        .split(|character: char| !character.is_ascii_digit())
        .next()
        .and_then(|digits| digits.parse().ok())
}

/// Poll the whole pre-crash batch from offset 0; `Ok(count)` of messages seen.
async fn poll_all(client: &IggyClient) -> Result<u32, IggyError> {
    let polled = client
        .poll_messages(
            &Identifier::named(STREAM_NAME).expect("stream identifier"),
            &Identifier::named(TOPIC_NAME).expect("topic identifier"),
            PARTITION_ID,
            &Consumer::default(),
            &PollingStrategy::offset(0),
            PollOptions {
                count: MESSAGES_COUNT,
                ..PollOptions::default()
            },
        )
        .await?;
    Ok(polled.messages.len() as u32)
}

/// Find the single partition directory's superblock record on `node`, `None`
/// while no record exists yet (a partition group that never left view 0 has an
/// empty superblock, and its slot files may not exist at all).
///
/// Located by walking the node's data directory for `superblock.a`, skipping the
/// metadata plane's record, so the test does not hard-code the
/// `streams/<s>/topics/<t>/partitions/<p>` layout. Exactly one partition group
/// exists in this test.
///
/// # Panics
/// If a slot holds bytes that do not verify: no step here corrupts one, so that
/// is a real durability bug, and reading it as "not written yet" would time the
/// pollers out on a misleading message.
fn read_partition_superblock_state(data_path: &Path) -> Option<VsrState> {
    let dir = find_partition_superblock_dir(data_path)?;
    let slot_a = std::fs::read(dir.join(SLOT_FILE_NAMES[0])).ok();
    let slot_b = std::fs::read(dir.join(SLOT_FILE_NAMES[1])).ok();
    match decode_slots(slot_a.as_deref(), slot_b.as_deref()) {
        SuperblockContents::Present(payload) => VsrState::try_from(payload.as_slice()).ok(),
        SuperblockContents::Empty => None,
        SuperblockContents::Unreadable { version } => panic!(
            "partition superblock at {} is unreadable (version {version:?}); \
             no test step corrupts it",
            dir.display()
        ),
    }
}

fn find_partition_superblock_dir(root: &Path) -> Option<PathBuf> {
    let mut pending = vec![root.to_path_buf()];
    while let Some(dir) = pending.pop() {
        // The metadata plane keeps its own superblock under `<data>/metadata`;
        // only partition records are under test here.
        if dir.file_name().is_some_and(|name| name == "metadata") {
            continue;
        }
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                pending.push(path);
            } else if path
                .file_name()
                .is_some_and(|name| name == SLOT_FILE_NAMES[0])
            {
                return Some(dir);
            }
        }
    }
    None
}

/// Poll `node`'s partition superblock until it holds a settled advanced view
/// (`log_view >= 1`, which implies `view >= 1`). Panics on timeout.
async fn wait_for_advanced_partition_view(harness: &TestHarness, node: usize) -> VsrState {
    let data_path = harness.node(node).data_path();
    let deadline = Instant::now() + CONVERGE_TIMEOUT;
    loop {
        if let Some(state) = read_partition_superblock_state(&data_path)
            && state.log_view >= 1
        {
            return state;
        }
        assert!(
            Instant::now() < deadline,
            "node {node} did not persist a settled advanced partition view \
             (log_view >= 1) within {CONVERGE_TIMEOUT:?}"
        );
        sleep(POLL_INTERVAL).await;
    }
}

/// Poll until some node serves the whole pre-crash batch. Panics on timeout.
async fn wait_until_partition_serves(harness: &TestHarness, nodes: &[usize]) {
    let deadline = Instant::now() + CONVERGE_TIMEOUT;
    loop {
        for &node in nodes {
            if let Ok(builder) = harness.node(node).tcp_client()
                && let Ok(client) = builder.with_root_login().connect().await
                && poll_all(&client).await == Ok(MESSAGES_COUNT)
            {
                return;
            }
        }
        assert!(
            Instant::now() < deadline,
            "no node served the {MESSAGES_COUNT} pre-crash messages within \
             {CONVERGE_TIMEOUT:?}"
        );
        sleep(POLL_INTERVAL).await;
    }
}
