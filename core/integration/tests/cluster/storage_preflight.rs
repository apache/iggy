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
use super::metadata_membership::{
    await_voters, bind_learner, create_stream, logged_in, promote, refused_boot, remove_voter,
};
use super::storage_verification_gate::{copy_directory, output_since};
use iggy::prelude::*;
use integration::harness::{TestHarness, cargo_bin_path, disk};
use integration::iggy_harness;
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::time::{Instant, sleep};

const BUDGET: Duration = Duration::from_secs(60);
const POLL: Duration = Duration::from_millis(100);
const STATIC_NODES: [u8; 3] = [0, 1, 2];
const UNBOUND_DISK: &str = "00000000000000000000000000000000";
const STREAM_NAME: &str = "preflight-data";
const TOPIC_NAME: &str = "events";
const STORED_OFFSET: u64 = 3;
const BATCHES: u32 = 5;
const MESSAGES_PER_BATCH: u32 = 10;
const REFUSED: &str = "partition copies that boot cannot serve as they are";

/// Damage to one stopped copy and the diagnosis preflight must give.
type Damage = (&'static str, fn(&Path), &'static [&'static str]);

const DAMAGES: [Damage; 9] = [
    ("history", corrupt_history, &["cannot read history.pending"]),
    ("receipt", corrupt_receipts, &["receipt checkpoint"]),
    ("install", interrupt_install, &[".install-backup"]),
    ("missing", remove_copy, &["needs history from a peer"]),
    (
        "message",
        flip_message_byte,
        // The checkpoint covers the batch or the prepare WAL still references it.
        &[
            "but the WAL checkpoint requires",
            "referenced segment message checksum mismatch",
        ],
    ),
    (
        "frontier",
        remove_wal_frontier,
        &["needs history from a peer"],
    ),
    (
        "superblock",
        rot_superblock,
        &["a copy holds bytes that do not verify"],
    ),
    (
        "position",
        store_position_past_the_data,
        &["stored offset 1000000"],
    ),
    (
        "link",
        link_out_of_the_data,
        &["unexpected symbolic link at"],
    ),
];

#[iggy_harness(
    cluster_nodes = 3,
    server(
        sharding.cpu_allocation = "0..1",
        cluster.auth.enabled = true,
        cluster.auth.shared_secret = "storage-preflight-test-secret-0123456789abcdef"
    )
)]
async fn given_disk_bindings_only_in_the_wal_when_a_stopped_disk_lost_its_identity_should_refuse_it(
    harness: &mut TestHarness,
) {
    let client = logged_in(harness, 0).await;
    await_static_disks_bound(&client).await;
    for name in ["preflight-first", "preflight-second", "preflight-third"] {
        create_stream(&client, name).await;
    }
    drop(client);
    harness.stop_all_at_once().await.expect("stop the voters");

    let server = cargo_bin_path("iggy-server").expect("server binary");
    for slot in STATIC_NODES.map(usize::from) {
        let node = harness.node(slot);
        let data = node.data_path();
        assert!(
            !data.join("metadata").join("snapshot.bin").exists(),
            "replica {slot} checkpointed, so its bindings are not only in the WAL"
        );
        let data_before = every_file(&data);
        let intact = node
            .storage_preflight(&server, slot, &HashMap::new())
            .expect("run the preflight");
        assert!(
            intact.status.success(),
            "replica {slot}: {}",
            String::from_utf8_lossy(&intact.stderr)
        );
        assert_eq!(every_file(&data), data_before, "replica {slot}");

        let copy = harness.test_dir().join(format!("identity-less-{slot}"));
        copy_directory(&data, &copy);
        fs::remove_file(copy.join("storage.identity")).expect("drop the disk identity");
        let copy_before = every_file(&copy);
        let refused = node
            .storage_preflight(
                &server,
                slot,
                &HashMap::from([("IGGY_PATH".to_owned(), copy.display().to_string())]),
            )
            .expect("run the preflight");
        let stderr = String::from_utf8_lossy(&refused.stderr);
        assert!(
            !refused.status.success()
                && stderr.contains(&format!(
                    "found disk {UNBOUND_DISK} in replica slot {slot}, but metadata binds slot {slot} to"
                )),
            "replica {slot}: {stderr}"
        );
        assert_eq!(every_file(&copy), copy_before, "replica {slot}");
    }
}

#[iggy_harness(
    cluster_nodes = 3,
    server(
        sharding.cpu_allocation = "0..1",
        cluster.auth.enabled = true,
        cluster.auth.shared_secret = "storage-preflight-test-secret-0123456789abcdef"
    )
)]
async fn given_a_removed_voter_when_preflighting_its_stopped_disk_should_refuse_it_as_boot_does(
    harness: &mut TestHarness,
) {
    let client = logged_in(harness, 0).await;
    bind_learner(harness, &client, 3).await;
    promote(&client, &[3], 0).await;
    await_voters(&client, &[0, 1, 2, 3]).await;
    create_stream(&client, "before-the-removal").await;
    let earlier = harness.node(3).stdout_plain();
    remove_voter(&client, 3, 0).await;
    await_voters(&client, &STATIC_NODES).await;
    await_output(harness, 3, &earlier, "at Cut {").await;
    drop(client);
    harness.stop_node(3).expect("stop the removed voter");

    let server = cargo_bin_path("iggy-server").expect("server binary");
    let data = harness.node(3).data_path();
    let before = every_file(&data);
    let refused = harness
        .node(3)
        .storage_preflight(&server, 3, &HashMap::new())
        .expect("run the preflight");
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(
        !refused.status.success() && stderr.contains("node 3 left the metadata group"),
        "{stderr}"
    );
    assert_eq!(every_file(&data), before);
    let refusal = refused_boot(harness, 3);
    if stderr_is_captured() {
        assert!(
            refusal.contains("node 3 left the metadata group"),
            "{refusal}"
        );
    }
}

#[iggy_harness(
    cluster_nodes = 3,
    server(
        sharding.cpu_allocation = "0..1",
        cluster.auth.enabled = true,
        cluster.auth.shared_secret = "storage-preflight-test-secret-0123456789abcdef"
    )
)]
async fn given_written_partitions_when_a_stopped_copy_is_damaged_should_distinguish_repairable_damage_and_change_no_byte(
    harness: &mut TestHarness,
) {
    let client = logged_in(harness, 0).await;
    await_static_disks_bound(&client).await;
    write_partition_data(&client).await;
    let slot = 1;
    let data = harness.node(slot).data_path();
    let deadline = Instant::now() + BUDGET;
    while disk::read_replicated_consumer_offset(&data) != Some(STORED_OFFSET) {
        assert!(
            Instant::now() < deadline,
            "node {slot} did not persist the consumer offset"
        );
        sleep(POLL).await;
    }
    drop(client);
    harness.stop_all_at_once().await.expect("stop the voters");

    let server = cargo_bin_path("iggy-server").expect("server binary");
    let node = harness.node(slot);
    let data_before = every_file(&data);
    let intact = node
        .storage_preflight(&server, slot, &HashMap::new())
        .expect("run the preflight");
    let stdout = String::from_utf8_lossy(&intact.stdout);
    assert!(
        intact.status.success()
            && stdout.starts_with("Local storage preflight passed")
            && stdout.contains("Partition copies assigned: 1. Intact: 1."),
        "{stdout}{}",
        String::from_utf8_lossy(&intact.stderr)
    );
    assert_eq!(every_file(&data), data_before);

    let mut failures = Vec::new();
    let mut cases = Vec::new();
    for (label, damage, refusals) in DAMAGES {
        let copy = harness.test_dir().join(format!("damaged-{label}"));
        copy_preserving_links(&data, &copy);
        damage(&partition_directory(&copy));
        let copy_before = every_file(&copy);
        let refused = node
            .storage_preflight(
                &server,
                slot,
                &HashMap::from([("IGGY_PATH".to_owned(), copy.display().to_string())]),
            )
            .expect("run the preflight");
        let stderr = String::from_utf8_lossy(&refused.stderr);
        let expected = match label {
            "message" | "missing" | "frontier" | "receipt" => "Awaiting history: 1.",
            "position" | "install" => "Repairable by boot: 1.",
            _ => REFUSED,
        };
        let report = if expected == REFUSED {
            stderr.clone()
        } else {
            String::from_utf8_lossy(&refused.stdout)
        };
        if refused.status.success() != (expected != REFUSED)
            || !report.contains(expected)
            || !refusals.iter().any(|refusal| report.contains(refusal))
            || (label == "position" && !report.contains("emptied"))
            || (label == "link" && !report.contains("/escape"))
        {
            failures.push(format!("{label}: {report} {stderr}"));
        }
        assert_eq!(every_file(&copy), copy_before, "{label}");
        cases.push((label, copy));
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    for (label, copy) in cases {
        boot_inspected_copy(harness, slot, label, &copy).await;
    }
}

async fn boot_inspected_copy(harness: &mut TestHarness, slot: usize, label: &str, copy: &Path) {
    // Each run starts a complete, independent stopped history. No peer can
    // repair the next case using bytes written by an earlier run.
    for node in 0..STATIC_NODES.len() {
        let path = harness.node(node).data_path();
        let base = harness.test_dir().join(format!("stopped-{node}"));
        fs::rename(&path, &base).expect("keep the original disk");
        if node == slot {
            fs::rename(copy, &path).expect("install the preflighted disk");
        } else {
            copy_preserving_links(&base, &path);
        }
    }
    let earlier = harness.node(slot).stdout_plain();
    harness
        .start_nodes(&[0, 1, 2])
        .await
        .expect("start the stopped history");
    let outcome = match label {
        "history" => "unreadable history mark",
        "message" | "receipt" => "quarantined the refused segment files",
        "frontier" | "missing" => "partition state transfer installed",
        "superblock" => "recovery refused this partition",
        "position" => "recovered offsets ahead of partition data",
        "link" => "refusing the recovered segment chain",
        "install" => disk::PARTITION_RECOVERED_MARKER,
        _ => panic!("missing boot expectation for {label}"),
    };
    await_output(harness, slot, &earlier, outcome).await;
    if label == "position" {
        assert!(
            !partition_directory(&harness.node(slot).data_path())
                .join("offsets/emptied")
                .exists()
        );
    }
    if label == "install" {
        assert!(
            !partition_directory(&harness.node(slot).data_path())
                .join(".install-backup")
                .exists()
        );
    }
    harness
        .stop_all_at_once()
        .await
        .expect("stop the booted copies");
    for node in 0..STATIC_NODES.len() {
        let path = harness.node(node).data_path();
        let base = harness.test_dir().join(format!("stopped-{node}"));
        fs::rename(
            &path,
            harness.test_dir().join(format!("booted-{label}-{node}")),
        )
        .expect("preserve the boot outcome");
        fs::rename(base, path).expect("put the original disk back");
    }
}

fn corrupt_history(partition: &Path) {
    let directory = partition
        .ancestors()
        .find(|ancestor| ancestor.join("partition-initialization").is_dir())
        .expect("data root");
    fs::write(
        directory.join("partition-initialization/0/history.pending"),
        b"bad",
    )
    .expect("corrupt the history mark");
}

fn corrupt_receipts(partition: &Path) {
    let wal = wal_directory(partition);
    let mut found = false;
    for entry in fs::read_dir(&wal).expect("prepare WAL") {
        let path = entry.expect("WAL entry").path();
        if path.extension().is_some_and(|ext| ext == "checkpoint") {
            fs::write(path, b"bad").expect("damage the checkpoint");
            found = true;
        }
    }
    if !found {
        fs::write(wal.join("receipts-0.checkpoint"), b"bad")
            .expect("damage the installed checkpoint");
    }
}

fn remove_copy(partition: &Path) {
    fs::remove_dir_all(partition).expect("remove the isolated test copy");
}

fn interrupt_install(partition: &Path) {
    let backup = partition.join(".install-backup");
    fs::create_dir(&backup).expect("backup");
    for entry in fs::read_dir(partition).expect("stopped partition") {
        let entry = entry.expect("entry");
        if entry.path() != backup && entry.file_name() != "created.revision" {
            fs::rename(entry.path(), backup.join(entry.file_name()))
                .expect("move each installed file to the backup");
        }
    }
    fs::write(partition.join("superblock.a"), [0x5a; 128]).expect("incomplete replacement");
}

async fn write_partition_data(client: &TcpClient) {
    client
        .create_stream(STREAM_NAME, &StreamCreateOptions::default())
        .await
        .expect("create the stream");
    let stream = Identifier::named(STREAM_NAME).expect("stream name");
    let topic = Identifier::named(TOPIC_NAME).expect("topic name");
    client
        .create_topic(
            &stream,
            TOPIC_NAME,
            &TopicCreateOptions {
                partitions_count: Some(1),
                message_expiry: Some(IggyExpiry::NeverExpire),
                ..TopicCreateOptions::default()
            },
        )
        .await
        .expect("create the topic");
    for batch in 0..BATCHES {
        let mut messages: Vec<IggyMessage> = (0..MESSAGES_PER_BATCH)
            .map(|message| {
                IggyMessage::builder()
                    .payload(format!("preflight-{batch}-{message}").into())
                    .build()
                    .expect("build a message")
            })
            .collect();
        client
            .send_messages(
                &stream,
                &topic,
                &Partitioning::partition_id(0),
                &mut messages,
            )
            .await
            .expect("send a batch");
    }
    client
        .store_consumer_offset(
            &Consumer::new(Identifier::numeric(1).expect("consumer identifier")),
            &stream,
            &topic,
            Some(0),
            STORED_OFFSET,
        )
        .await
        .expect("store a consumer offset");
    // A stopped replica applies only the ops a later prepare proves committed.
    create_stream(client, "preflight-commit-proof").await;
}

/// The one partition directory under the data directory `root`.
fn partition_directory(root: &Path) -> PathBuf {
    let mut found = Vec::new();
    for stream in fs::read_dir(root.join("streams")).expect("streams") {
        let topics = stream.expect("stream").path().join("topics");
        for topic in fs::read_dir(topics).expect("topics") {
            let partitions = topic.expect("topic").path().join("partitions");
            for partition in fs::read_dir(partitions).expect("partitions") {
                found.push(partition.expect("partition").path());
            }
        }
    }
    assert_eq!(found.len(), 1, "{found:?}");
    found.remove(0)
}

fn flip_message_byte(partition: &Path) {
    let log = fs::read_dir(partition)
        .expect("partition")
        .map(|entry| entry.expect("entry").path())
        .find(|path| path.extension().is_some_and(|extension| extension == "log"))
        .expect("a segment log");
    let mut bytes = fs::read(&log).expect("segment log");
    let last = bytes.len() - 1;
    bytes[last] ^= 0xFF;
    fs::write(&log, bytes).expect("damage the segment log");
}

fn remove_wal_frontier(partition: &Path) {
    fs::remove_file(wal_directory(partition).join("frontier")).expect("remove the frontier");
}

/// A superblock slot whose bytes fail their checksum.
fn rot_superblock(partition: &Path) {
    for slot in ["superblock.a", "superblock.b"] {
        fs::write(partition.join(slot), [0x5a; 128]).expect("write a rotten slot");
    }
}

/// A bare offset record, as builds before the checksum wrote it.
fn store_position_past_the_data(partition: &Path) {
    let consumers = partition.join("offsets").join("consumers");
    let _copied = fs::copy(consumers.join("1"), partition.join("offsets/emptied"))
        .expect("stale emptied marker");
    fs::write(consumers.join("2"), 1_000_000u64.to_le_bytes()).expect("store a position");
}

fn link_out_of_the_data(partition: &Path) {
    let target = partition
        .ancestors()
        .nth(7)
        .expect("fixture root")
        .join("link-target");
    fs::write(&target, b"unrelated").expect("link target");
    std::os::unix::fs::symlink(target, partition.join("escape")).expect("link out");
}

fn wal_directory(partition: &Path) -> PathBuf {
    fs::read_dir(partition)
        .expect("partition")
        .map(|entry| entry.expect("entry").path())
        .find(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with("prepares-"))
        })
        .expect("a prepare WAL")
}

/// Copy `source` to `destination`, linking every further name of a file to its first copy.
fn copy_preserving_links(source: &Path, destination: &Path) {
    let mut copied = HashMap::new();
    copy_tree(source, destination, &mut copied);
}

fn copy_tree(source: &Path, destination: &Path, copied: &mut HashMap<(u64, u64), PathBuf>) {
    fs::create_dir(destination).expect("create the copy directory");
    for entry in fs::read_dir(source).expect("list the stopped disk") {
        let entry = entry.expect("disk entry");
        let metadata = fs::symlink_metadata(entry.path()).expect("entry metadata");
        let target = destination.join(entry.file_name());
        if metadata.is_dir() {
            copy_tree(&entry.path(), &target, copied);
        } else if let Some(first) = copied.get(&(metadata.dev(), metadata.ino())) {
            fs::hard_link(first, &target).expect("link a further name");
        } else {
            fs::copy(entry.path(), &target).expect("copy a stopped file");
            let _: Option<PathBuf> = copied.insert((metadata.dev(), metadata.ino()), target);
        }
    }
}

async fn await_static_disks_bound(client: &TcpClient) {
    let deadline = Instant::now() + BUDGET;
    loop {
        let members = client
            .get_cluster_members_page(&PageQuery::default())
            .await
            .expect("read the members");
        if members.members.items.len() == STATIC_NODES.len()
            && members
                .members
                .items
                .iter()
                .all(|member| member.storage_incarnation.is_bound())
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the static disks did not bind: {members:?}"
        );
        sleep(POLL).await;
    }
}

async fn await_output(harness: &TestHarness, node: usize, earlier: &str, marker: &str) {
    let deadline = Instant::now() + BUDGET;
    loop {
        let output = output_since(harness.node(node).stdout_plain(), earlier);
        if output.lines().any(|line| line.contains(marker)) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "node {node} never logged {marker:?}"
        );
        sleep(POLL).await;
    }
}

/// Every entry under `directory`: a directory, a link with its target, or a
/// file with its bytes, its link count and its inode, which names its hard links.
fn every_file(directory: &Path) -> BTreeMap<PathBuf, StoredEntry> {
    let mut entries = BTreeMap::new();
    let mut pending = vec![directory.to_owned()];
    while let Some(next) = pending.pop() {
        for entry in fs::read_dir(&next).expect("list a stopped directory") {
            let path = entry.expect("directory entry").path();
            let metadata = fs::symlink_metadata(&path).expect("entry metadata");
            let stored = if metadata.is_dir() {
                pending.push(path.clone());
                StoredEntry::Directory
            } else if metadata.is_symlink() {
                StoredEntry::Link(fs::read_link(&path).expect("read a link"))
            } else {
                StoredEntry::File {
                    bytes: fs::read(&path).expect("read a stopped file"),
                    links: metadata.nlink(),
                    inode: metadata.ino(),
                }
            };
            let _: Option<StoredEntry> = entries.insert(path, stored);
        }
    }
    entries
}

/// One entry of a stopped data directory.
#[derive(Debug, PartialEq, Eq)]
enum StoredEntry {
    Directory,
    Link(PathBuf),
    File {
        bytes: Vec<u8>,
        links: u64,
        inode: u64,
    },
}
