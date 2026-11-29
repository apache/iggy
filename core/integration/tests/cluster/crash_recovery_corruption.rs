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

//! Recovery from on-disk corruption, staged as offline byte surgery: a node is
//! stopped gracefully, one file under its data dir is mutated, and the node is
//! started again. The scenarios split along the durability contract:
//!
//! - A stop without surgery, graceful or SIGKILL, tears nothing. Recovery
//!   still drops the sparse index entries past the WAL checkpoint, because
//!   the WAL replay indexes that tail again, but it must not report damage.
//! - A torn tail of a partition segment `.log` or `.index` is the shape a
//!   crash legitimately leaves behind; recovery must absorb it without the
//!   replica silently diverging from its peers.
//! - Interior damage to the metadata WAL or a superblock slot can only be
//!   bit-rot or operator error, never a torn append, so boot must refuse
//!   loudly and the node heals by rejoining from a clean slate.
//! - Losing a persisted body named by the durable WAL quarantines the partition
//!   for peer recovery while preserving the damaged files for inspection.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use iggy::prelude::*;
use iggy_common::Durability;
use integration::harness::{TestHarness, disk};
use integration::iggy_harness;
use test_case::test_matrix;
use tokio::time::sleep;

const STREAM_NAME: &str = "corruption-stream";
const TOPIC_NAME: &str = "corruption-topic";
const PARTITION_ID: u32 = 0;

/// Bounds an election, a rejoin, or a state-transfer heal on slow CI runners.
const CONVERGE_TIMEOUT: Duration = Duration::from_secs(60);
/// Budget for eagerly flushed batches to land in a node's segment files.
const FLUSH_INSTALL_TIMEOUT: Duration = Duration::from_secs(20);
const POLL_INTERVAL: Duration = Duration::from_millis(250);

/// Garbage appended to a segment `.log`: shorter than a batch command header,
/// so recovery must classify it as a torn tail, not a decodable batch.
const TORN_LOG_GARBAGE: usize = 40;
/// Garbage appended to a segment `.index`: deliberately NOT a multiple of the
/// 24-byte sparse entry stride, the torn shape a mid-entry crash leaves.
const TORN_INDEX_GARBAGE: usize = 10;
/// Filler byte for surgery. 0xA5 decodes as neither a valid batch command
/// header nor a plausible index position.
const GARBAGE_BYTE: u8 = 0xA5;
/// Metadata ops produced before the WAL surgery, so a flip at one quarter of
/// the file provably lands ahead of many complete committed entries.
const WAL_FODDER_STREAMS: usize = 20;
/// View of a partition group that never left view 0.
const INITIAL_VIEW: u32 = 0;

/// Sparse index entry layout, mirrored from `partitions::iggy_index::IggyIndex`
/// (which the `integration` crate does not depend on): three little-endian
/// u64s, `offset`, `timestamp`, `position`.
const INDEX_ENTRY_SIZE: usize = 3 * size_of::<u64>();
const INDEX_ENTRY_POSITION_AT: usize = 2 * size_of::<u64>();

/// Batches produced before the index-ahead-of-log surgery. High enough that
/// the damaged node's index holds several flush chunks at either role's
/// cadence (a primary flushes per op, a backup per committed range).
const INDEX_AHEAD_BATCHES: u32 = 30;
/// Flush chunks the damaged node's index must hold for the surgery to leave a
/// real surviving prefix behind the one entry it strands past the log end.
const MIN_INDEX_ENTRIES: usize = 4;
/// Batches produced before the graceful stop, far below the default
/// 1024-message flush threshold, so the shutdown flush is what indexes them.
const GRACEFUL_STOP_BATCHES: u32 = 10;
/// The recovery WARN lines for a torn or damaged segment. A boot after a stop
/// that tore nothing must log neither.
const SEGMENT_DAMAGE_MARKERS: [&str; 2] = [
    "discarding torn tail bytes",
    "recovered segment bounds by walking the log",
];
/// Infix of the directory the refusal path renames a partition's segment files
/// into (`partitions::state_transfer::quarantine_partition_files`).
const FENCED_DIR_MARKER: &str = ".fenced.";
/// WAL recovery discards the unpublished records it cannot vouch for, here the
/// ones whose bodies are gone, before the index is rebuilt.
const UNPUBLISHED_TAIL_MARKER: &str = "discarding unpublished partition WAL records";
const PARTITION_WAL_REFUSAL_MARKER: &str = "prepare WAL at";
const SHARD_STARTED_MARKER: &str = "server shard initialized";
const FIRST_RECONCILE_ROUND_MARKER: &str = "full reconcile round complete";

#[iggy_harness(cluster_nodes = 3, server(metadata.journal_slots = "256"))]
async fn given_a_coherent_older_disk_when_the_cluster_restarts_should_recover_the_acknowledged_metadata_and_partition_tail(
    harness: &mut TestHarness,
) {
    let nodes = [0, 1, 2];
    let mut acknowledged =
        seed_flushed_batches(harness, Durability::Persisted, "before-image", 2).await;
    let primary = disk::leader_node_index(harness).await;
    let partition_leader = partition_primary(harness, &nodes);
    let rewound = *nodes
        .iter()
        .find(|node| **node != primary && **node != partition_leader)
        .expect("common backup");
    let offline = *nodes
        .iter()
        .find(|node| **node != primary && **node != rewound)
        .expect("third voter");
    let directory = harness.node(rewound).data_path();
    let saved =
        tempfile::tempdir_in(directory.parent().expect("test directory")).expect("disk image");
    let image = saved.path().join("saved");
    harness.stop_node(rewound).expect("stop before copying");
    copy_stopped_directory(&directory, &image);
    let saved_view = disk::read_metadata_superblock_state(&directory)
        .expect("durable metadata view")
        .view;
    harness.start_node(rewound).expect("start the backup");
    let client = wait_until_cluster_serves(harness, &nodes, CONVERGE_TIMEOUT).await;
    acknowledged.extend(produce_acked(&client, "after-image", 1).await);
    wait_until_node_holds_payloads(
        harness,
        rewound,
        &[acknowledged.last().expect("acknowledgement").1.clone()],
        FLUSH_INSTALL_TIMEOUT,
        "the restarted backup follows the partition",
    )
    .await;
    harness.stop_node(offline).expect("withhold the third vote");
    let committed_name = "committed-after-the-disk-image";
    client
        .create_stream(committed_name, &StreamCreateOptions::default())
        .await
        .expect("metadata commit on the remaining voters");
    acknowledged.extend(produce_acked(&client, "committed-after-image", 1).await);
    let payloads: Vec<_> = acknowledged
        .iter()
        .map(|(_, value)| value.clone())
        .collect();
    wait_until_node_holds_payloads(
        harness,
        rewound,
        &payloads,
        FLUSH_INSTALL_TIMEOUT,
        "the disk acknowledged this history before rollback",
    )
    .await;
    assert_eq!(
        disk::read_metadata_superblock_state(&directory)
            .expect("pre-rollback metadata view")
            .view,
        saved_view
    );
    drop(client);
    harness.stop_all_at_once().await.expect("stop all voters");
    fs::rename(&directory, saved.path().join("newer"))
        .expect("retain the newer disk for inspection");
    fs::rename(&image, &directory).expect("restore the complete older disk");
    let stalled = harness
        .start_nodes(&[rewound, offline])
        .await
        .expect_err("the shorter histories cannot commit a login");
    assert!(
        stalled
            .to_string()
            .contains("Timed out waiting for VSR cluster readiness"),
        "{stalled}"
    );
    harness
        .start_node(primary)
        .expect("bring back the durable copy");
    let recovered = wait_until_cluster_serves(harness, &nodes, CONVERGE_TIMEOUT).await;
    assert!(
        recovered
            .get_stream(&Identifier::named(committed_name).expect("stream name"))
            .await
            .expect("metadata read")
            .is_some()
    );
    wait_for_acked_readable(&recovered, &acknowledged, CONVERGE_TIMEOUT)
        .await
        .expect("all committed offsets and payloads survived");
    wait_until_node_holds_payloads(
        harness,
        rewound,
        &payloads,
        CONVERGE_TIMEOUT,
        "the rolled back disk repaired its tail",
    )
    .await;
}

fn copy_stopped_directory(source: &Path, destination: &Path) {
    fs::create_dir(destination).expect("create disk image directory");
    for entry in fs::read_dir(source).expect("list stopped files") {
        let entry = entry.expect("disk image entry");
        let target = destination.join(entry.file_name());
        if entry.file_type().expect("file type").is_dir() {
            copy_stopped_directory(&entry.path(), &target);
        } else {
            fs::copy(entry.path(), target).expect("copy stopped file");
        }
    }
}

async fn create_stream_and_topic(client: &IggyClient, durability: Durability) {
    client
        .create_stream(STREAM_NAME, &StreamCreateOptions::default())
        .await
        .expect("create stream");
    // Eager flush makes committed batches visible to the on-disk oracles.
    let options = TopicCreateOptions {
        partitions_count: Some(1),
        message_expiry: Some(IggyExpiry::NeverExpire),
        messages_required_to_save: Some(1),
        durability,
        ..TopicCreateOptions::default()
    };
    client
        .create_topic(
            &Identifier::named(STREAM_NAME).unwrap(),
            TOPIC_NAME,
            &options,
        )
        .await
        .expect("create topic");
}

/// Create the test topic, produce `count` batches through the harness root
/// client and wait until every node's segment files hold them, so surgery
/// always finds the payloads on disk. The setup client is dropped before
/// returning.
async fn seed_flushed_batches(
    harness: &TestHarness,
    durability: Durability,
    payload_prefix: &str,
    count: u32,
) -> Vec<(u64, String)> {
    let client = harness.tcp_root_client().await.unwrap();
    create_stream_and_topic(&client, durability).await;
    let acked = produce_acked(&client, payload_prefix, count).await;
    let payloads: Vec<String> = acked.iter().map(|(_, payload)| payload.clone()).collect();
    for node in 0..harness.cluster_size() {
        wait_until_node_holds_payloads(
            harness,
            node,
            &payloads,
            FLUSH_INSTALL_TIMEOUT,
            "eager flush before the surgery",
        )
        .await;
    }
    acked
}

/// Produce one batch at a time until `backup`'s active index holds
/// `MIN_INDEX_ENTRIES` flush chunks, each batch on every node before the next.
/// A backup indexes one chunk per committed range it applies, and how many ops
/// one range spans depends on when the commits reached it.
async fn produce_until_indexed(
    harness: &TestHarness,
    backup: usize,
    acked: &mut Vec<(u64, String)>,
) {
    let client = harness.tcp_root_client().await.expect("root client");
    let backup_data = harness.node(backup).data_path();
    for extra in 0..=INDEX_AHEAD_BATCHES {
        let indexed = index_positions(&find_active_segment_file(&backup_data, "index")).len();
        if indexed >= MIN_INDEX_ENTRIES {
            return;
        }
        assert!(
            extra < INDEX_AHEAD_BATCHES,
            "the backup's index holds only {indexed} flush chunk(s) after {INDEX_AHEAD_BATCHES} \
             more batches, fewer than the {MIN_INDEX_ENTRIES} the surgery needs"
        );
        let batch = produce_acked(&client, &format!("index-more-{extra:05}"), 1).await;
        let batch_payloads: Vec<String> =
            batch.iter().map(|(_, payload)| payload.clone()).collect();
        for node in 0..harness.cluster_size() {
            wait_until_node_holds_payloads(
                harness,
                node,
                &batch_payloads,
                FLUSH_INSTALL_TIMEOUT,
                "eager flush of a batch that adds a flush chunk",
            )
            .await;
        }
        acked.extend(batch);
    }
}

/// Send `count` single-message batches, returning each confirmed
/// `(base_offset, payload)`.
async fn produce_acked(
    client: &IggyClient,
    payload_prefix: &str,
    count: u32,
) -> Vec<(u64, String)> {
    let stream = Identifier::named(STREAM_NAME).unwrap();
    let topic = Identifier::named(TOPIC_NAME).unwrap();
    let mut acked = Vec::with_capacity(count as usize);
    for index in 0..count {
        let payload = format!("{payload_prefix}-{index:05}");
        let mut messages = vec![
            IggyMessage::builder()
                .payload(payload.clone().into())
                .build()
                .expect("build message"),
        ];
        let response = client
            .send_messages(
                &stream,
                &topic,
                &Partitioning::partition_id(PARTITION_ID),
                &mut messages,
            )
            .await
            .unwrap_or_else(|error| panic!("send {payload}: {error}"));
        let confirmation = response
            .confirmations
            .first()
            .unwrap_or_else(|| panic!("the VSR server confirms every send, none for {payload}"));
        acked.push((confirmation.base_offset, payload));
    }
    acked
}

/// Poll from offset 0 until every acked `(offset, payload)` reads back at its
/// confirmed offset, or `budget` runs out; `Err` carries the last shortfall.
async fn wait_for_acked_readable(
    client: &IggyClient,
    acked: &[(u64, String)],
    budget: Duration,
) -> Result<(), String> {
    let stream = Identifier::named(STREAM_NAME).unwrap();
    let topic = Identifier::named(TOPIC_NAME).unwrap();
    let deadline = tokio::time::Instant::now() + budget;
    let want = acked.len() as u32 + 16;
    let mut state;
    loop {
        match client
            .poll_messages(
                &stream,
                &topic,
                PARTITION_ID,
                &Consumer::default(),
                &PollingStrategy::offset(0),
                PollOptions {
                    count: want,
                    ..PollOptions::default()
                },
            )
            .await
        {
            Ok(polled) => {
                let missing = acked.iter().find(|(offset, payload)| {
                    !polled.messages.iter().any(|message| {
                        message.header.offset == *offset
                            && message.payload.as_ref() == payload.as_bytes()
                    })
                });
                match missing {
                    None => return Ok(()),
                    Some((offset, _)) => {
                        state = format!(
                            "{} messages polled, offset {offset} missing or mismatched",
                            polled.messages.len()
                        );
                    }
                }
            }
            Err(error) => state = format!("poll failed: {error}"),
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(state);
        }
        sleep(POLL_INTERVAL).await;
    }
}

/// Connect a root client to the first node in `nodes` that accepts one.
async fn connect_any(harness: &TestHarness, nodes: &[usize]) -> Option<IggyClient> {
    for &node in nodes {
        if let Ok(builder) = harness.node(node).tcp_client()
            && let Ok(client) = builder.with_root_login().connect().await
        {
            return Some(client);
        }
    }
    None
}

/// Number of nodes the metadata roster marks as leader.
async fn leader_count(client: &IggyClient) -> Option<usize> {
    let metadata = client.get_cluster_metadata().await.ok()?;
    Some(
        metadata
            .nodes
            .iter()
            .filter(|node| node.role == ClusterNodeRole::Leader)
            .count(),
    )
}

/// Poll until one of `nodes` serves the test stream under exactly one leader.
async fn wait_until_cluster_serves(
    harness: &TestHarness,
    nodes: &[usize],
    budget: Duration,
) -> IggyClient {
    let stream = Identifier::named(STREAM_NAME).unwrap();
    let deadline = tokio::time::Instant::now() + budget;
    loop {
        if let Some(client) = connect_any(harness, nodes).await
            && matches!(client.get_stream(&stream).await, Ok(Some(_)))
            && leader_count(&client).await == Some(1)
        {
            return client;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "cluster did not serve the stream under a single leader within {budget:?}"
        );
        sleep(POLL_INTERVAL).await;
    }
}

/// Poll until `node`'s segment files hold all of `payloads`; `context` names
/// the phase for the deadline message.
async fn wait_until_node_holds_payloads(
    harness: &TestHarness,
    node: usize,
    payloads: &[String],
    budget: Duration,
    context: &str,
) {
    let data_path = harness.node(node).data_path();
    let deadline = tokio::time::Instant::now() + budget;
    loop {
        match disk::installed_payloads_complete(&data_path, payloads) {
            Ok(()) => return,
            Err(error) => assert!(
                tokio::time::Instant::now() < deadline,
                "node {node} did not hold every payload within {budget:?} ({context}): {error}"
            ),
        }
        sleep(POLL_INTERVAL).await;
    }
}

/// Under `IGGY_TEST_VERBOSE` the server's output is inherited rather than
/// captured, so a boot-refusal error cannot carry the child's diagnostic
/// text; the `Err` itself stays the load-bearing assertion.
pub(super) fn stderr_is_captured() -> bool {
    std::env::var("IGGY_TEST_VERBOSE").is_err()
}

/// The leader index and the first backup index.
async fn pick_backup(harness: &TestHarness) -> (usize, usize) {
    let leader = disk::leader_node_index(harness).await;
    let backup = (0..harness.cluster_size())
        .find(|index| *index != leader)
        .expect("a 3-node cluster has a backup");
    (leader, backup)
}

/// Primary of the highest partition view any of `nodes` has persisted. The
/// metadata and partition planes change views independently, so the roster
/// leader does not name the partition primary.
fn partition_primary(harness: &TestHarness, nodes: &[usize]) -> usize {
    let view = nodes
        .iter()
        .map(|&node| {
            disk::read_partition_superblock_state(&harness.node(node).data_path())
                .map_or(INITIAL_VIEW, |state| state.view)
        })
        .max()
        .unwrap_or(INITIAL_VIEW);
    view as usize % harness.cluster_size()
}

/// Poll the survivors' partition superblocks until a view whose primary is not
/// `former` is persisted; until then `former` still owns the partition.
async fn wait_for_partition_successor(
    harness: &TestHarness,
    former: usize,
    budget: Duration,
) -> usize {
    let survivors: Vec<usize> = (0..harness.cluster_size())
        .filter(|index| *index != former)
        .collect();
    let deadline = tokio::time::Instant::now() + budget;
    loop {
        let primary = partition_primary(harness, &survivors);
        if primary != former {
            return primary;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the survivors did not elect a partition primary to succeed node {former} within \
             {budget:?}"
        );
        sleep(POLL_INTERVAL).await;
    }
}

/// The ACTIVE (highest base offset) partition segment file with `extension`
/// under a node's data dir.
fn find_active_segment_file(data_path: &Path, extension: &str) -> PathBuf {
    let mut matches = Vec::new();
    let _ = disk::walk(data_path, &mut |path| {
        let named_like_segment = path
            .file_stem()
            .and_then(|stem| stem.to_str())
            .is_some_and(|stem| stem.len() == 20 && stem.bytes().all(|byte| byte.is_ascii_digit()));
        if named_like_segment && path.extension().is_some_and(|found| found == extension) {
            matches.push(path.to_path_buf());
        }
        false
    });
    matches.sort();
    matches.pop().unwrap_or_else(|| {
        panic!(
            "no segment .{extension} found under {}",
            data_path.display()
        )
    })
}

fn append_garbage(path: &Path, count: usize) {
    let mut bytes =
        fs::read(path).unwrap_or_else(|error| panic!("read {}: {error}", path.display()));
    bytes.extend(std::iter::repeat_n(GARBAGE_BYTE, count));
    fs::write(path, bytes).unwrap_or_else(|error| panic!("write {}: {error}", path.display()));
}

/// Cut `path` down to exactly `length` bytes. The owning process is already
/// dead, so nothing can be holding the file open against the truncation.
fn truncate_to(path: &Path, length: u64) {
    fs::OpenOptions::new()
        .write(true)
        .open(path)
        .and_then(|file| file.set_len(length))
        .unwrap_or_else(|error| panic!("truncate {} to {length}: {error}", path.display()));
}

/// The `position` of every whole entry in a segment `.index`, in file order.
///
/// One entry is written per flushed chunk and points at that chunk's FIRST
/// batch, so every position is both an absolute byte offset into the paired
/// `.log` and a batch boundary in it.
fn index_positions(path: &Path) -> Vec<u64> {
    let bytes = fs::read(path).unwrap_or_else(|error| panic!("read {}: {error}", path.display()));
    entry_positions(&bytes)
}

fn entry_positions(index: &[u8]) -> Vec<u64> {
    index
        .as_chunks::<INDEX_ENTRY_SIZE>()
        .0
        .iter()
        .map(|entry| {
            let mut position = [0u8; size_of::<u64>()];
            position.copy_from_slice(&entry[INDEX_ENTRY_POSITION_AT..]);
            u64::from_le_bytes(position)
        })
        .collect()
}

/// Poll until every shard of `node` ended its first full reconcile round. The
/// round opens the partitions the shard stores, once the node's metadata is
/// proven, after the restart returns.
async fn wait_for_first_reconcile_rounds(harness: &TestHarness, node: usize) {
    let deadline = tokio::time::Instant::now() + CONVERGE_TIMEOUT;
    loop {
        let log = harness.node(node).stdout_plain();
        let shards = log.matches(SHARD_STARTED_MARKER).count();
        let reconciled = log
            .lines()
            .filter(|line| {
                line.contains(FIRST_RECONCILE_ROUND_MARKER) && line.contains("trigger=Boot")
            })
            .count();
        if shards > 0 && reconciled >= shards {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{reconciled} of the {shards} shards of node {node} ended their first reconcile round \
             within {CONVERGE_TIMEOUT:?}"
        );
        sleep(POLL_INTERVAL).await;
    }
}

/// Without a captured log: poll until the restarted node rewrote the index the
/// cut left behind, or repair grew the log past the cut.
async fn wait_for_reopened_segment(
    index_path: &Path,
    log_path: &Path,
    positions_before: &[u64],
    cut_at: u64,
) {
    let deadline = tokio::time::Instant::now() + CONVERGE_TIMEOUT;
    loop {
        let index_rewritten =
            fs::read(index_path).is_ok_and(|index| entry_positions(&index) != positions_before);
        let log_grown = fs::metadata(log_path).is_ok_and(|meta| meta.len() != cut_at);
        if index_rewritten || log_grown {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the restarted node did not reopen {} within {CONVERGE_TIMEOUT:?}",
            log_path.display()
        );
        sleep(POLL_INTERVAL).await;
    }
}

/// Poll until recovery moved `original` into a fenced directory, and return
/// where it went.
async fn wait_for_quarantined_file(data_path: &Path, original: &Path) -> PathBuf {
    let deadline = tokio::time::Instant::now() + CONVERGE_TIMEOUT;
    loop {
        if let Some(fenced) = fenced_segment_paths(data_path)
            .into_iter()
            .find(|path| path.file_name() == original.file_name())
        {
            return fenced;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the damaged public segment {} was not quarantined within {CONVERGE_TIMEOUT:?}",
            original.display()
        );
        sleep(POLL_INTERVAL).await;
    }
}

/// Payloads from `expected` whose bytes appear anywhere in `haystack`. The
/// payloads are fixed-width, so none is a prefix of another and a plain
/// substring search cannot cross-match them.
fn payloads_within(haystack: &[u8], expected: &[String]) -> Vec<String> {
    expected
        .iter()
        .filter(|payload| {
            haystack
                .windows(payload.len())
                .any(|window| window == payload.as_bytes())
        })
        .cloned()
        .collect()
}

/// Segment files a boot refusal renamed aside on this node. Once written the
/// fenced directory stays, so an empty result is a stable verdict rather than
/// a snapshot that catch-up could invalidate.
fn fenced_segment_paths(data_path: &Path) -> Vec<PathBuf> {
    let mut fenced = Vec::new();
    let _ = disk::walk(data_path, &mut |path| {
        if path.to_string_lossy().contains(FENCED_DIR_MARKER) {
            fenced.push(path.to_path_buf());
        }
        false
    });
    fenced
}

/// Size of every partition segment file with `extension` under `data_paths`,
/// keyed by path.
fn segment_file_sizes(data_paths: &[PathBuf], extension: &str) -> BTreeMap<PathBuf, u64> {
    let mut sizes = BTreeMap::new();
    for data_path in data_paths {
        let _ = disk::walk(data_path, &mut |path| {
            if disk::is_segment_log(path) {
                let file = path.with_extension(extension);
                // A missing file reads as empty, so a removed file shows as truncated.
                let size = fs::metadata(&file).map_or(0, |meta| meta.len());
                sizes.insert(file, size);
            }
            false
        });
    }
    sizes
}

/// Under `IGGY_TEST_VERBOSE` no stdout file exists to read, which would make
/// the check vacuous, so it runs only when the output is captured.
fn assert_no_segment_damage_reported(harness: &TestHarness, node: usize) {
    if !stderr_is_captured() {
        return;
    }
    for marker in SEGMENT_DAMAGE_MARKERS {
        assert!(
            !harness.node(node).stdout_contains(marker),
            "node {node} reported segment damage ({marker:?}) after a stop that tore nothing"
        );
    }
}

/// Flip one interior byte at `numerator/denominator` of the file's length.
fn flip_interior_byte(path: &Path, numerator: u64, denominator: u64) {
    let mut bytes =
        fs::read(path).unwrap_or_else(|error| panic!("read {}: {error}", path.display()));
    assert!(
        bytes.len() >= 1024,
        "{} holds only {} bytes; the surgery needs a file large enough that an \
         interior flip provably precedes complete entries",
        path.display(),
        bytes.len()
    );
    let at = (bytes.len() as u64 * numerator / denominator) as usize;
    bytes[at] ^= 0xFF;
    fs::write(path, bytes).unwrap_or_else(|error| panic!("write {}: {error}", path.display()));
}

/// Byte-compare the partition segment `.log` files across all nodes, panicking
/// with the violated `invariant` plus a per-file diff on divergence.
fn assert_segment_logs_identical(data_paths: &[PathBuf], invariant: &str) {
    let per_node: Vec<_> = data_paths
        .iter()
        .map(|root| disk::collect_comparable_files(root, false))
        .collect();
    assert!(
        per_node[0].keys().any(|key| key.ends_with(".log")),
        "node 0 holds no segment .log; the comparison would be vacuous"
    );
    let mut problems = Vec::new();
    for (key, reference) in &per_node[0] {
        for (node, files) in per_node.iter().enumerate().skip(1) {
            match files.get(key) {
                None => problems.push(format!("`{key}` missing on node {node}")),
                Some(bytes) if bytes != reference => {
                    problems.push(disk::describe_mismatch(key, 0, reference, node, bytes));
                }
                Some(_) => {}
            }
        }
    }
    assert!(problems.is_empty(), "{invariant}:\n{}", problems.join("\n"));
}

/// A graceful stop tears nothing. Below the default flush thresholds the
/// committed batches stay unindexed until the shutdown flush writes their
/// sparse index entry past the WAL checkpoint, and the next boot drops that
/// entry. The boot must keep every `.log` byte and must not report segment
/// damage, and every acked offset must still read back.
#[iggy_harness(cluster_nodes = 3)]
async fn given_a_graceful_stop_when_the_cluster_restarts_should_not_report_segment_damage(
    harness: &mut TestHarness,
) {
    let client = harness.tcp_root_client().await.unwrap();
    client
        .create_stream(STREAM_NAME, &StreamCreateOptions::default())
        .await
        .expect("create stream");
    // Not `create_stream_and_topic`: its eager flush indexes every batch at
    // commit, and this spec needs the shutdown flush to write the index.
    client
        .create_topic(
            &Identifier::named(STREAM_NAME).unwrap(),
            TOPIC_NAME,
            &TopicCreateOptions {
                partitions_count: Some(1),
                ..TopicCreateOptions::default()
            },
        )
        .await
        .expect("create topic");
    let acked = produce_acked(&client, "graceful-stop", GRACEFUL_STOP_BATCHES).await;
    drop(client);

    let data_paths: Vec<PathBuf> = harness
        .all_servers()
        .iter()
        .map(|server| server.data_path())
        .collect();
    harness
        .stop_all_at_once()
        .await
        .expect("stop every node gracefully");
    let stopped_indexes = segment_file_sizes(&data_paths, "index");
    assert!(
        stopped_indexes.values().any(|size| *size > 0),
        "the graceful stop must index the committed batches; index files: {stopped_indexes:?}"
    );
    let stopped_logs = segment_file_sizes(&data_paths, "log");

    harness
        .start()
        .await
        .expect("start every node on its own data");
    let restarted_logs = segment_file_sizes(&data_paths, "log");
    let truncated: Vec<String> = stopped_logs
        .iter()
        .filter_map(|(path, &stopped_size)| {
            let restarted_size = restarted_logs.get(path).copied().unwrap_or(0);
            (restarted_size < stopped_size).then(|| {
                format!(
                    "{}: {stopped_size} -> {restarted_size} bytes",
                    path.display()
                )
            })
        })
        .collect();
    assert!(
        truncated.is_empty(),
        "the boot after a graceful stop truncated segment logs:\n{}",
        truncated.join("\n")
    );

    let client = harness.tcp_root_client().await.unwrap();
    wait_for_acked_readable(&client, &acked, CONVERGE_TIMEOUT)
        .await
        .unwrap_or_else(|state| {
            panic!("every acked offset must poll back after the graceful restart: {state}")
        });
    for node in 0..harness.cluster_size() {
        assert_no_segment_damage_reported(harness, node);
    }
}

/// A SIGKILL without surgery tears nothing, yet it leaves the sparse index
/// entries that eager flushes wrote past the WAL checkpoint, and the reboot
/// drops them. The reboot must not report segment damage, and the node must
/// still converge on every ack.
#[iggy_harness(cluster_nodes = 3)]
async fn given_index_entries_past_the_checkpoint_when_a_killed_node_reboots_should_not_report_segment_damage(
    harness: &mut TestHarness,
) {
    let client = harness.tcp_root_client().await.unwrap();
    create_stream_and_topic(&client, Durability::Replicated).await;
    let acked = produce_acked(&client, "killed-reboot", INDEX_AHEAD_BATCHES).await;
    let payloads: Vec<String> = acked.iter().map(|(_, payload)| payload.clone()).collect();
    for node in 0..harness.cluster_size() {
        wait_until_node_holds_payloads(
            harness,
            node,
            &payloads,
            FLUSH_INSTALL_TIMEOUT,
            "eager flush before the kill",
        )
        .await;
    }
    drop(client);

    let (_, backup) = pick_backup(harness).await;
    harness.kill_node(backup).expect("SIGKILL the backup");
    let index_path = find_active_segment_file(&harness.node(backup).data_path(), "index");
    assert!(
        !index_positions(&index_path).is_empty(),
        "the eager flushes must leave index entries for the reboot to drop"
    );

    harness
        .restart_node(backup)
        .unwrap_or_else(|error| panic!("the killed backup must reboot on its own data: {error}"));
    wait_until_node_holds_payloads(
        harness,
        backup,
        &payloads,
        CONVERGE_TIMEOUT,
        "rejoin after the reboot",
    )
    .await;
    let nodes: Vec<usize> = (0..harness.cluster_size()).collect();
    let client = wait_until_cluster_serves(harness, &nodes, CONVERGE_TIMEOUT).await;
    wait_for_acked_readable(&client, &acked, CONVERGE_TIMEOUT)
        .await
        .unwrap_or_else(|state| {
            panic!("every acked offset must poll back after the killed node reboots: {state}")
        });
    assert_no_segment_damage_reported(harness, backup);
}

/// A torn tail of garbage on the active segment `.log` must be truncated for
/// good by recovery: the walked bounds govern both the on-disk length and the
/// reopened write cursor, so post-recovery appends land exactly where their
/// index entries point. The spec asserts the outcomes that used to break: the
/// node survives its NEXT restart (a stale cursor bricked it as message/index
/// divergence), every acked offset still reads back, and the at-rest `.log`
/// bytes stay identical across replicas (resurrected garbage diverged them).
#[iggy_harness(cluster_nodes = 3)]
async fn given_a_torn_segment_tail_when_a_node_recovers_should_keep_size_counter_consistent(
    harness: &mut TestHarness,
) {
    let mut acked = seed_flushed_batches(harness, Durability::Persisted, "pre-torn", 30).await;

    // The setup client was pinned to node 0, which is the backup whenever the
    // leader sits elsewhere; harness clients never reconnect, so produce
    // through the leader, which stays up across both backup restarts.
    let (leader, backup) = pick_backup(harness).await;
    let client = harness
        .root_client_for_node(leader)
        .await
        .expect("connect a producer to the leader");
    harness.stop_node(backup).expect("stop the backup");
    let segment_log = find_active_segment_file(&harness.node(backup).data_path(), "log");
    append_garbage(&segment_log, TORN_LOG_GARBAGE);

    harness
        .restart_node(backup)
        .expect("recovery must absorb a torn segment tail and boot");

    acked.extend(produce_acked(&client, "post-torn", 30).await);
    let all_payloads: Vec<String> = acked.iter().map(|(_, payload)| payload.clone()).collect();
    for node in 0..harness.cluster_size() {
        wait_until_node_holds_payloads(
            harness,
            node,
            &all_payloads,
            CONVERGE_TIMEOUT,
            "replication after the torn-tail recovery",
        )
        .await;
    }

    harness.restart_node(backup).unwrap_or_else(|error| {
        panic!(
            "a node must restart cleanly over a segment it repaired and then \
             appended to; boot error: {error}"
        )
    });
    let nodes: Vec<usize> = (0..harness.cluster_size()).collect();
    let client = wait_until_cluster_serves(harness, &nodes, CONVERGE_TIMEOUT).await;
    wait_for_acked_readable(&client, &acked, CONVERGE_TIMEOUT)
        .await
        .unwrap_or_else(|state| {
            panic!("every acked offset must poll back after the torn-tail recovery: {state}")
        });

    let data_paths: Vec<PathBuf> = harness
        .all_servers()
        .iter()
        .map(|server| server.data_path())
        .collect();
    harness
        .stop()
        .await
        .expect("stop the cluster for the at-rest comparison");
    assert_segment_logs_identical(
        &data_paths,
        "segment .log files must stay byte-identical across replicas after a \
         torn-tail recovery",
    );
}

/// A torn tail on the segment `.index` (10 bytes, not a multiple of the
/// 24-byte entry stride) must not poison later entries: recovery floors the
/// index to whole entries and truncates the partial tail off the file, so
/// every subsequent entry keeps the stride-from-0 addressing readers assume.
/// The spec asserts the node survives its NEXT restart (an unaligned write
/// cursor used to make the following recovery decode a garbage-straddling
/// entry and refuse the partition) and every acked offset still reads back.
#[iggy_harness(cluster_nodes = 3)]
async fn given_a_torn_index_tail_when_a_node_recovers_should_not_misalign_subsequent_entries(
    harness: &mut TestHarness,
) {
    let mut acked =
        seed_flushed_batches(harness, Durability::Persisted, "pre-torn-index", 30).await;

    // The setup client was pinned to node 0, which is the backup whenever the
    // leader sits elsewhere; harness clients never reconnect, so produce
    // through the leader, which stays up across both backup restarts.
    let (leader, backup) = pick_backup(harness).await;
    let client = harness
        .root_client_for_node(leader)
        .await
        .expect("connect a producer to the leader");
    harness.stop_node(backup).expect("stop the backup");
    let segment_index = find_active_segment_file(&harness.node(backup).data_path(), "index");
    append_garbage(&segment_index, TORN_INDEX_GARBAGE);

    harness
        .restart_node(backup)
        .expect("a torn index tail is a whole-entry floor away from clean; boot must succeed");

    acked.extend(produce_acked(&client, "post-torn-index", 30).await);
    let all_payloads: Vec<String> = acked.iter().map(|(_, payload)| payload.clone()).collect();
    wait_until_node_holds_payloads(
        harness,
        backup,
        &all_payloads,
        CONVERGE_TIMEOUT,
        "replication after the torn-index recovery",
    )
    .await;

    harness.restart_node(backup).unwrap_or_else(|error| {
        panic!(
            "a node must restart cleanly over an index it repaired and then \
             appended to; boot error: {error}"
        )
    });

    let nodes: Vec<usize> = (0..harness.cluster_size()).collect();
    let client = wait_until_cluster_serves(harness, &nodes, CONVERGE_TIMEOUT).await;
    wait_for_acked_readable(&client, &acked, CONVERGE_TIMEOUT)
        .await
        .unwrap_or_else(|state| {
            panic!("every acked offset must poll back after the torn-index recovery: {state}")
        });
}

/// Primary-side counterpart of the backup torn-tail specs: the torn file is
/// the partition primary's. A restarted node rejoins as a backup under an
/// elected successor, so the post-torn batches reach its reopened segment by
/// replication. Same contract as the backup `.log` spec: boot over the tear,
/// survive the NEXT restart after that append, every acked offset reads back,
/// at-rest segment bytes identical.
async fn require_torn_primary_recovery(harness: &mut TestHarness, extension: &str, garbage: usize) {
    let mut acked = seed_flushed_batches(harness, Durability::Persisted, "pre-torn", 30).await;

    let nodes: Vec<usize> = (0..harness.cluster_size()).collect();
    let primary = partition_primary(harness, &nodes);
    harness.stop_node(primary).expect("stop the primary");
    let torn_file = find_active_segment_file(&harness.node(primary).data_path(), extension);
    append_garbage(&torn_file, garbage);

    harness.restart_node(primary).unwrap_or_else(|error| {
        panic!("a primary must boot over a torn segment .{extension} tail: {error}")
    });

    let successor = wait_for_partition_successor(harness, primary, CONVERGE_TIMEOUT).await;
    let client = harness
        .root_client_for_node(successor)
        .await
        .expect("connect a producer to the successor primary");
    acked.extend(produce_acked(&client, "post-torn", 30).await);
    let all_payloads: Vec<String> = acked.iter().map(|(_, payload)| payload.clone()).collect();
    for node in 0..harness.cluster_size() {
        wait_until_node_holds_payloads(
            harness,
            node,
            &all_payloads,
            CONVERGE_TIMEOUT,
            "replication onto the reopened segment after the torn-tail recovery",
        )
        .await;
    }

    harness.restart_node(primary).unwrap_or_else(|error| {
        panic!(
            "a node must restart cleanly over a segment it repaired as the primary and then \
             appended to as a backup; boot error: {error}"
        )
    });
    let client = wait_until_cluster_serves(harness, &nodes, CONVERGE_TIMEOUT).await;
    wait_for_acked_readable(&client, &acked, CONVERGE_TIMEOUT)
        .await
        .unwrap_or_else(|state| {
            panic!(
                "every acked offset must poll back after the primary-side torn-tail recovery: \
                 {state}"
            )
        });

    let data_paths: Vec<PathBuf> = harness
        .all_servers()
        .iter()
        .map(|server| server.data_path())
        .collect();
    harness
        .stop()
        .await
        .expect("stop the cluster for the at-rest comparison");
    disk::assert_replica_data_identical(&data_paths, false);
}

/// Primary-side `.log` variant; see `TORN_LOG_GARBAGE` for the torn shape.
#[iggy_harness(cluster_nodes = 3)]
async fn given_a_torn_segment_tail_when_the_primary_recovers_should_rejoin_without_diverging(
    harness: &mut TestHarness,
) {
    require_torn_primary_recovery(harness, "log", TORN_LOG_GARBAGE).await;
}

/// Primary-side `.index` variant; see `TORN_INDEX_GARBAGE` for the torn shape.
#[iggy_harness(cluster_nodes = 3)]
async fn given_a_torn_index_tail_when_the_primary_recovers_should_rejoin_without_diverging(
    harness: &mut TestHarness,
) {
    require_torn_primary_recovery(harness, "index", TORN_INDEX_GARBAGE).await;
}

/// Replicated storage rebuilds a stale index from the surviving log and refills
/// the tail from peers. Persisted storage syncs bodies before publishing WAL
/// references, so deleting that tail must quarantine the damaged partition.
/// Peer recovery must restore every acknowledged message without wiping the node.
#[iggy_harness(cluster_nodes = 3)]
#[test_matrix([Durability::Replicated, Durability::Persisted])]
async fn given_an_index_ahead_of_a_truncated_log_when_a_node_recovers_should_preserve_acked_messages(
    harness: &mut TestHarness,
    durability: Durability,
) {
    let mut acked =
        seed_flushed_batches(harness, durability, "index-ahead", INDEX_AHEAD_BATCHES).await;

    // The leader keeps quorum and serving throughout, so the damaged node
    // always has a peer to catch up from. SIGKILL rather than a graceful stop:
    // the shape under test is a crash, and no shutdown hook may run to
    // reconcile the two files first.
    let (_, backup) = pick_backup(harness).await;
    produce_until_indexed(harness, backup, &mut acked).await;
    let payloads: Vec<String> = acked.iter().map(|(_, payload)| payload.clone()).collect();
    harness.kill_node(backup).expect("SIGKILL the backup");

    let backup_data = harness.node(backup).data_path();
    let log_path = find_active_segment_file(&backup_data, "log");
    // Paired by stem, not by a second `find_active_segment_file` sweep, so the
    // index provably describes the log being cut.
    let index_path = log_path.with_extension("index");
    let positions = index_positions(&index_path);
    assert!(
        positions.len() >= MIN_INDEX_ENTRIES,
        "the backup's index holds only {} flush chunk(s), fewer than the {MIN_INDEX_ENTRIES} \
         the surgery needs to leave a real surviving prefix behind the stranded entry",
        positions.len()
    );
    let log_size = fs::metadata(&log_path)
        .map(|meta| meta.len())
        .unwrap_or_else(|error| panic!("stat {}: {error}", log_path.display()));
    // Keep whole batches and strand the last index entry past the log end.
    // Persisted WAL references lose the same bytes through their hard link.
    let cut_at = positions[positions.len() - 1];
    assert!(
        cut_at > 0 && cut_at < log_size,
        "the last entry's position {cut_at} must sit inside the {log_size}-byte log"
    );
    truncate_to(&log_path, cut_at);
    let truncated =
        fs::read(&log_path).unwrap_or_else(|error| panic!("read {}: {error}", log_path.display()));
    let surviving = payloads_within(&truncated, &payloads);
    assert!(
        !surviving.is_empty() && surviving.len() < payloads.len(),
        "the surgery must keep a real prefix and remove a real tail; {} of {} payloads \
         survived the cut at byte {cut_at}",
        surviving.len(),
        payloads.len()
    );

    if durability == Durability::Persisted {
        harness
            .restart_node(backup)
            .expect("the backup restarts over the damaged partition");
        // The partition opens once the restarted node's metadata is proven, after
        // the restart returns.
        let refused_log = wait_for_quarantined_file(&backup_data, &log_path).await;
        if stderr_is_captured() {
            assert!(
                harness
                    .node(backup)
                    .stdout_contains(PARTITION_WAL_REFUSAL_MARKER),
                "recovery must diagnose the damaged partition WAL"
            );
        }
        assert_eq!(
            fs::read(&refused_log).expect("read the quarantined segment"),
            truncated,
            "quarantine must preserve the damaged segment for diagnosis"
        );
        let survivors: Vec<usize> = (0..harness.cluster_size())
            .filter(|node| *node != backup)
            .collect();
        let client = wait_until_cluster_serves(harness, &survivors, CONVERGE_TIMEOUT).await;
        wait_for_acked_readable(&client, &acked, CONVERGE_TIMEOUT)
            .await
            .unwrap_or_else(|state| {
                panic!("the surviving quorum must preserve every ack: {state}")
            });
    } else {
        harness.restart_node(backup).unwrap_or_else(|error| {
            panic!(
                "an index ahead of its replicated log must be rebuilt instead of failing: {error}"
            )
        });
        if stderr_is_captured() {
            wait_for_first_reconcile_rounds(harness, backup).await;
        } else {
            wait_for_reopened_segment(&index_path, &log_path, &positions, cut_at).await;
        }

        // WAL recovery keeps the unpublished records whose bodies survived and
        // discards the rest; peer repair can immediately refill them.
        // Read the index first so a log still at the cut proves it cannot describe later bytes.
        //
        // The rebuild's stride is its own, so the entry COUNT is not the spec.
        // What is: the index describes only bytes the walk proved, which is the
        // property the stranded entry violated.
        let recovered_positions = index_positions(&index_path);
        let recovered_index_len = fs::metadata(&index_path)
            .map(|meta| meta.len())
            .unwrap_or_else(|error| panic!("stat {}: {error}", index_path.display()));
        let recovered_log_len = fs::metadata(&log_path)
            .map(|meta| meta.len())
            .unwrap_or_else(|error| panic!("stat {}: {error}", log_path.display()));
        if recovered_log_len == cut_at {
            assert_eq!(
                recovered_index_len as usize % INDEX_ENTRY_SIZE,
                0,
                "the recovered index must hold whole entries; it is {recovered_index_len} bytes"
            );
            assert!(
                !recovered_positions.is_empty(),
                "the {cut_at}-byte log holds whole batches, so the rebuilt index must not be empty"
            );
            assert!(
                recovered_positions
                    .iter()
                    .all(|position| *position < cut_at),
                "every rebuilt entry must open inside the {cut_at}-byte log, got \
             {recovered_positions:?}"
            );
        }

        let fenced = fenced_segment_paths(&backup_data);
        assert!(
            fenced.is_empty(),
            "the unpublished records whose bodies are gone must be discarded for peer \
             repair, without quarantining the segment chain: {fenced:?}"
        );
        // `fenced_segment_paths` walks past unreadable directories, so an empty
        // result alone could be vacuous: the files must still be where boot found
        // them.
        assert!(
            log_path.exists() && index_path.exists(),
            "the segment files must stay in place after recovery; missing under {}",
            backup_data.display()
        );
        // `restart_node` truncates the node's stdout log, so a marker found here
        // was logged by the boot just performed. Under `IGGY_TEST_VERBOSE` the
        // child's output is inherited and no file exists to read, which would make
        // either check vacuous.
        if stderr_is_captured() {
            assert!(
                !harness
                    .node(backup)
                    .stdout_contains("refusing the recovered segment chain"),
                "boot must absorb an index that outruns its log, not refuse the chain"
            );
            assert!(
                harness
                    .node(backup)
                    .stdout_contains(UNPUBLISHED_TAIL_MARKER),
                "boot must discard the unpublished WAL records whose bodies are gone \
                 ({UNPUBLISHED_TAIL_MARKER:?}); recovery took another path"
            );
        }
    }

    wait_until_node_holds_payloads(
        harness,
        backup,
        &payloads,
        CONVERGE_TIMEOUT,
        "recovery of the truncated tail",
    )
    .await;

    let nodes: Vec<usize> = (0..harness.cluster_size()).collect();
    let client = wait_until_cluster_serves(harness, &nodes, CONVERGE_TIMEOUT).await;
    wait_for_acked_readable(&client, &acked, CONVERGE_TIMEOUT)
        .await
        .unwrap_or_else(|state| {
            panic!("every acked offset must poll back after the truncated-log recovery: {state}")
        });

    let data_paths: Vec<PathBuf> = harness
        .all_servers()
        .iter()
        .map(|server| server.data_path())
        .collect();
    harness
        .stop()
        .await
        .expect("stop the cluster for the at-rest comparison");
    disk::assert_replica_data_identical(&data_paths, false);
}

/// An interior flip in the metadata WAL is bit-rot, not a torn append: a
/// complete committed entry follows the damage, so truncating would discard
/// acked history. Boot must refuse with the interior-corruption diagnostic,
/// the surviving quorum must keep serving, and the node heals by rejoining
/// from a clean slate (state transfer).
#[iggy_harness(cluster_nodes = 3)]
async fn given_interior_wal_corruption_when_a_node_boots_should_refuse_and_heal_via_clean_slate(
    harness: &mut TestHarness,
) {
    let client = harness.tcp_root_client().await.unwrap();
    create_stream_and_topic(&client, Durability::Persisted).await;
    let mut acked = produce_acked(&client, "pre-fault", 20).await;
    // Extra committed metadata ops so the flip at one quarter of the WAL
    // provably precedes many complete entries.
    for index in 0..WAL_FODDER_STREAMS {
        client
            .create_stream(
                &format!("wal-fodder-{index:02}"),
                &StreamCreateOptions::default(),
            )
            .await
            .expect("create fodder stream");
    }
    let pre_payloads: Vec<String> = acked.iter().map(|(_, payload)| payload.clone()).collect();
    for node in 0..harness.cluster_size() {
        wait_until_node_holds_payloads(
            harness,
            node,
            &pre_payloads,
            FLUSH_INSTALL_TIMEOUT,
            "eager flush before the surgery",
        )
        .await;
    }
    drop(client);

    let (_, backup) = pick_backup(harness).await;
    harness.stop_node(backup).expect("stop the backup");
    let wal_path = harness
        .node(backup)
        .data_path()
        .join("metadata/journal.wal");
    flip_interior_byte(&wal_path, 1, 4);

    let error = harness
        .restart_node(backup)
        .expect_err("boot over an interior-corrupt WAL must refuse, not truncate");
    if stderr_is_captured() {
        let diagnostics = error.to_string();
        assert!(
            diagnostics.contains("refusing to truncate"),
            "the boot refusal must name the interior WAL corruption (\"refusing to \
             truncate\"), got: {diagnostics}"
        );
    }

    let survivors: Vec<usize> = (0..harness.cluster_size())
        .filter(|index| *index != backup)
        .collect();
    let survivor_client = wait_until_cluster_serves(harness, &survivors, CONVERGE_TIMEOUT).await;
    acked.extend(produce_acked(&survivor_client, "post-fault", 10).await);
    wait_for_acked_readable(&survivor_client, &acked, CONVERGE_TIMEOUT)
        .await
        .unwrap_or_else(|state| {
            panic!("the surviving quorum must keep serving all acked offsets: {state}")
        });

    harness
        .restart_node_from_clean_slate(backup)
        .expect("a clean-slate rejoin heals the corrupt-WAL node");
    let all_payloads: Vec<String> = acked.iter().map(|(_, payload)| payload.clone()).collect();
    wait_until_node_holds_payloads(
        harness,
        backup,
        &all_payloads,
        CONVERGE_TIMEOUT,
        "state-transfer heal after the clean-slate rejoin",
    )
    .await;
}

/// A superblock slot whose bytes no longer verify, beside a valid sibling, is
/// bit-rot whose lost `sequence` may have been the newer generation: falling
/// back could walk consensus state backwards, so boot must refuse. The
/// surviving quorum keeps serving and a clean-slate rejoin heals the node.
#[iggy_harness(cluster_nodes = 3)]
async fn given_a_corrupt_superblock_slot_when_a_node_boots_should_refuse_boot(
    harness: &mut TestHarness,
) {
    let mut acked = seed_flushed_batches(harness, Durability::Persisted, "pre-fault", 20).await;

    // A quiet cluster at view 0 has an EMPTY metadata superblock: the record
    // is first persisted when a replica adopts an advanced view. Force a view
    // change by stopping the view-0 metadata primary (replica 0), wait for a
    // survivor to persist `view >= 1`, then bring node 0 back so a full
    // quorum survives the later surgery victim.
    harness
        .stop_node(0)
        .expect("stop the view-0 metadata primary");
    let view_change_deadline = tokio::time::Instant::now() + CONVERGE_TIMEOUT;
    while (1..harness.cluster_size())
        .all(|node| disk::read_metadata_superblock_state(&harness.node(node).data_path()).is_none())
    {
        assert!(
            tokio::time::Instant::now() < view_change_deadline,
            "no survivor persisted a metadata superblock record after the primary stop"
        );
        sleep(POLL_INTERVAL).await;
    }
    harness
        .restart_node(0)
        .expect("rejoin the old primary so the cluster is whole before the surgery");
    let nodes: Vec<usize> = (0..harness.cluster_size()).collect();
    let client = wait_until_cluster_serves(harness, &nodes, CONVERGE_TIMEOUT).await;
    // A recovering replica takes no prepares, so holding this batch proves node
    // 0's partition left its recovery fence and counts toward the quorum again.
    let rejoined = produce_acked(&client, "rejoined", 1).await;
    let rejoined_payloads: Vec<String> = rejoined
        .iter()
        .map(|(_, payload)| payload.clone())
        .collect();
    wait_until_node_holds_payloads(
        harness,
        0,
        &rejoined_payloads,
        CONVERGE_TIMEOUT,
        "the restarted node's partition recovery",
    )
    .await;
    acked.extend(rejoined);
    drop(client);

    // The surgery victim: a node holding a durable record that is not the
    // current leader, so stopping it leaves a serving quorum.
    let leader = disk::leader_node_index(harness).await;
    let backup = (1..harness.cluster_size())
        .find(|node| {
            *node != leader
                && disk::read_metadata_superblock_state(&harness.node(*node).data_path()).is_some()
        })
        .expect("a non-leader survivor holds a durable superblock record");
    let backup_data = harness.node(backup).data_path();

    harness.stop_node(backup).expect("stop the backup");
    let slot_path = ["superblock.a", "superblock.b"]
        .iter()
        .map(|name| backup_data.join("metadata").join(name))
        .find(|path| fs::metadata(path).is_ok_and(|meta| meta.len() > 0))
        .expect("at least one non-empty superblock slot exists");
    // Flip one byte halfway into the record: past the header, inside the
    // checksummed payload, so the slot classifies as corrupt (not absent).
    let mut bytes = fs::read(&slot_path)
        .unwrap_or_else(|error| panic!("read {}: {error}", slot_path.display()));
    let at = bytes.len() / 2;
    bytes[at] ^= 0xFF;
    fs::write(&slot_path, bytes)
        .unwrap_or_else(|error| panic!("write {}: {error}", slot_path.display()));

    let error = harness
        .restart_node(backup)
        .expect_err("boot over a corrupt superblock slot must refuse even beside a valid sibling");
    if stderr_is_captured() {
        // The refusal reaches stderr as the recovery error's Display text with
        // its source chain inlined, so the unreadable-copy message is the marker.
        let diagnostics = error.to_string();
        assert!(
            diagnostics.contains("superblock present but a copy holds bytes that do not verify"),
            "the boot refusal must name the unreadable superblock, got: {diagnostics}"
        );
    }

    let survivors: Vec<usize> = (0..harness.cluster_size())
        .filter(|index| *index != backup)
        .collect();
    let survivor_client = wait_until_cluster_serves(harness, &survivors, CONVERGE_TIMEOUT).await;
    acked.extend(produce_acked(&survivor_client, "post-fault", 10).await);
    wait_for_acked_readable(&survivor_client, &acked, CONVERGE_TIMEOUT)
        .await
        .unwrap_or_else(|state| {
            panic!("the surviving quorum must keep serving all acked offsets: {state}")
        });

    harness
        .restart_node_from_clean_slate(backup)
        .expect("a clean-slate rejoin heals the corrupt-superblock node");
    let all_payloads: Vec<String> = acked.iter().map(|(_, payload)| payload.clone()).collect();
    wait_until_node_holds_payloads(
        harness,
        backup,
        &all_payloads,
        CONVERGE_TIMEOUT,
        "state-transfer heal after the clean-slate rejoin",
    )
    .await;
}
