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

#![cfg(target_os = "linux")]

mod ledger;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::{self, Display, Formatter};
use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use iggy::prelude::*;
use iggy_binary_protocol::batch::decode_batch_slice;
use iggy_binary_protocol::{REPLICA_WIRE_REVISION, WireUserHeaders};
use iggy_common::wire_conversions::user_headers_from_wire;
use iggy_common::{ClusterUid, HeaderKey, HeaderValue, UserHeaders};
use integration::harness::disk::{self, SegmentReader};
use integration::harness::{ServerHandle, TestHarness, TestServerConfig};
use serial_test::parallel;
use tokio::time::{Instant, sleep, timeout};

use self::ledger::{
    AcknowledgementClass, Effect, Ledger, Mismatch, Observation, ObservedRecord, PartitionKey,
    StoredOffset, TargetIncarnation,
};
use super::common_move::create_topic;
use super::partition_move_storage::assert_storage_preflight;
use super::release_compatibility::{ServerBuild, assert_stopped_cleanly};
use super::storage_verification_gate::copy_directory;

const VOTERS: usize = 3;
const CHAIN_STREAM: &str = "chain-stream";
const CHAIN_TOPIC: &str = "chain-topic";
const ORIGIN_STREAM: &str = "chain-origin";
const ORIGIN_TOPIC: &str = "chain-origin-topic";
const PARTITION_ID: u32 = 0;
const DURABILITY: Durability = Durability::Persisted;
const CONSUMER_ID: u32 = 7;
const READ_BATCH: u32 = 100;
/// Far more metadata operations than one forced checkpoint of 256 journal slots needs.
const MAX_CHECKPOINT_STREAMS: usize = 400;
const DEADLINE: Duration = Duration::from_secs(120);
const POLL_INTERVAL: Duration = Duration::from_millis(200);
const CHECKPOINT_MARKER: &str = "forced checkpoint completed";
const AUTH_SECRET: &str = "release-chain-test-secret-0123456789abcdef";
const RESTORED_BRANCH: u32 = 1;

/// A build the history crosses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Release {
    Revision14,
    Revision15,
    Revision16,
    Revision17,
    Revision23,
    Candidate,
}

impl Release {
    /// The `AUDIT_<side>_SERVER` and `AUDIT_<side>_CONFIG` pair naming the build.
    const fn side(self) -> &'static str {
        match self {
            Self::Revision14 => "CHAIN_14",
            Self::Revision15 => "CHAIN_15",
            Self::Revision16 => "CHAIN_16",
            Self::Revision17 => "CHAIN_17",
            Self::Revision23 => "CHAIN_23",
            Self::Candidate => "CHAIN_CANDIDATE",
        }
    }

    const fn wire(self) -> u32 {
        match self {
            Self::Revision14 => 14,
            Self::Revision15 => 15,
            Self::Revision16 => 16,
            Self::Revision17 => 17,
            Self::Revision23 => 23,
            Self::Candidate => REPLICA_WIRE_REVISION,
        }
    }

    const fn pinned_version(self) -> Option<&'static str> {
        match self {
            Self::Revision14 | Self::Revision15 | Self::Revision16 | Self::Revision17 => {
                Some("0.10.1-edge.4")
            }
            Self::Revision23 => Some("0.10.1-edge.16"),
            Self::Candidate => None,
        }
    }
}

/// One build with the configuration that its preflight and boot read.
struct ChainBuild {
    release: Release,
    build: ServerBuild,
    version: String,
    launch: LaunchIdentity,
}

impl ChainBuild {
    fn from_env(release: Release) -> Self {
        let side = release.side();
        let build = ServerBuild::from_env(side);
        let variable = format!("AUDIT_{side}_CONFIG");
        let config = std::env::var(&variable).unwrap_or_else(|_| panic!("missing {variable}"));
        let launch = LaunchIdentity {
            executable: PathBuf::from(&build.executable),
            config: PathBuf::from(config),
        };
        let output = Command::new(&launch.executable)
            .arg("--version")
            .output()
            .expect("run the server with --version");
        assert!(output.status.success(), "{release} --version failed");
        let version = String::from_utf8(output.stdout).expect("server version");
        let version = version.trim().to_owned();
        if let Some(expected) = release.pinned_version() {
            assert_eq!(
                version.split_whitespace().last(),
                Some(expected),
                "{release}"
            );
        }
        Self {
            release,
            build,
            version,
            launch,
        }
    }

    fn select(&self, harness: &mut TestHarness) {
        for slot in 0..VOTERS {
            self.build.select(harness.node_mut(slot));
        }
    }

    fn target(&self, boot: u32, entry_node: usize) -> TargetIncarnation {
        TargetIncarnation {
            boot,
            build: self.release.to_string(),
            entry_node,
        }
    }
}

/// The executable and configuration a process must run with.
#[derive(Debug, Clone)]
struct LaunchIdentity {
    executable: PathBuf,
    config: PathBuf,
}

impl LaunchIdentity {
    fn check(&self, server: &ServerHandle) -> Result<(), LaunchMismatch> {
        let pid = server.process_id().expect("a running server");
        let expected = ExecutableIdentity::of(&self.executable);
        let running_executable = ExecutableIdentity::of(Path::new(&format!("/proc/{pid}/exe")));
        if running_executable != expected {
            return Err(LaunchMismatch::Executable {
                expected,
                running: running_executable,
            });
        }
        let running_config = process_environment(pid).remove("IGGY_CONFIG_PATH");
        if running_config.as_deref().map(Path::new) != Some(self.config.as_path()) {
            return Err(LaunchMismatch::Configuration {
                expected: self.config.clone(),
                running: running_config,
            });
        }
        Ok(())
    }
}

/// An executable by path and inode, so another file at the same path fails.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ExecutableIdentity {
    path: PathBuf,
    device: u64,
    inode: u64,
}

impl ExecutableIdentity {
    fn of(path: &Path) -> Self {
        let metadata =
            fs::metadata(path).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
        Self {
            path: fs::canonicalize(path)
                .unwrap_or_else(|error| panic!("{}: {error}", path.display())),
            device: metadata.dev(),
            inode: metadata.ino(),
        }
    }
}

#[derive(Debug)]
enum LaunchMismatch {
    Executable {
        expected: ExecutableIdentity,
        running: ExecutableIdentity,
    },
    Configuration {
        expected: PathBuf,
        running: Option<String>,
    },
}

/// The three voters, the ledger of everything sent to them and the ids the
/// two partitions got on revision 14.
struct History {
    harness: TestHarness,
    ledger: Ledger,
    chain: PartitionKey,
    origin: PartitionKey,
    members: BTreeMap<PartitionKey, Vec<Vec<u8>>>,
    consumer: Consumer,
    uid: ClusterUid,
    boot: u32,
}

impl History {
    /// Boot three authenticated voters on the first build, create both
    /// topics and write the origin records that no later boot touches.
    async fn form(first: &ChainBuild) -> Self {
        let settings = [
            ("IGGY_SHARDING_CPU_ALLOCATION", "2"),
            ("IGGY_METADATA_JOURNAL_SLOTS", "256"),
            ("IGGY_CLUSTER_COORDINATOR_REPLICA_CONNECTIONS_PER_PEER", "1"),
            ("IGGY_CLUSTER_AUTH_ENABLED", "true"),
            ("IGGY_CLUSTER_AUTH_SHARED_SECRET", AUTH_SECRET),
        ]
        .into_iter()
        .map(|(key, value)| (key.to_owned(), value.to_owned()))
        .collect();
        let mut harness = TestHarness::builder()
            .cluster_nodes(VOTERS)
            .server(TestServerConfig::builder().extra_envs(settings).build())
            .build()
            .expect("build the three-voter harness");
        let uid = boot_voters(&mut harness, first, 0, None).await;
        let client = harness
            .root_client_for_node(0)
            .await
            .expect("log in to slot 0");
        let mut ledger = Ledger::new();
        let options = TopicCreateOptions {
            partitions_count: Some(1),
            replication_factor: Some(3),
            durability: DURABILITY,
            consumer_offset_durability: DURABILITY,
            ..TopicCreateOptions::default()
        };
        let mut members = BTreeMap::new();
        let mut keys = Vec::new();
        for (stream, topic) in [(ORIGIN_STREAM, ORIGIN_TOPIC), (CHAIN_STREAM, CHAIN_TOPIC)] {
            record_stream(&mut ledger, &client, stream, first.target(0, 0))
                .await
                .expect("create the stream");
            let (stream_id, topic_id) = create_topic(&client, stream, topic, &options).await;
            let key = PartitionKey {
                stream: stream_id,
                topic: topic_id,
                partition: PARTITION_ID,
            };
            let _: Option<Vec<Vec<u8>>> = members.insert(key, topic_members(&client, key).await);
            keys.push(key);
        }
        let duplicate =
            record_stream(&mut ledger, &client, ORIGIN_STREAM, first.target(0, 0)).await;
        assert!(
            matches!(duplicate, Err(IggyError::StreamNameAlreadyExists(_))),
            "a second {ORIGIN_STREAM} must be refused: {duplicate:?}"
        );
        let mut history = Self {
            harness,
            ledger,
            origin: keys[0],
            chain: keys[1],
            members,
            consumer: Consumer::new(Identifier::numeric(CONSUMER_ID).expect("consumer id")),
            uid,
            boot: 0,
        };
        let clients = history.clients().await;
        let mut offsets = Vec::new();
        for (entry, client) in clients.iter().enumerate() {
            let payload = format!(
                "origin written once on {} through slot {entry}",
                first.release
            );
            offsets.push(
                history
                    .append(client, history.origin, first, entry, payload)
                    .await,
            );
        }
        history
            .store_offset(&clients[0], history.origin, offsets[1], first)
            .await;
        history
    }

    /// One append per entry node, one awaited store, a forced checkpoint and
    /// a tail behind it. `unknown` adds a send whose reply the client drops.
    async fn write_epoch(&mut self, build: &ChainBuild, unknown: bool) {
        let clients = self.clients().await;
        let mut offsets = Vec::new();
        for (entry, client) in clients.iter().enumerate() {
            let payload = format!(
                "chain boot {} on {} through slot {entry}",
                self.boot, build.release
            );
            offsets.push(self.append(client, self.chain, build, entry, payload).await);
        }
        self.store_offset(&clients[0], self.chain, offsets[1], build)
            .await;
        if unknown {
            self.send_without_reply(&clients[VOTERS - 1], build).await;
        }
        let checkpoints: Vec<usize> = self
            .harness
            .all_servers()
            .iter()
            .map(|node| node.stdout_occurrences(CHECKPOINT_MARKER))
            .collect();
        let mut created = 0;
        while created % 8 != 0
            || self
                .harness
                .all_servers()
                .iter()
                .zip(&checkpoints)
                .any(|(node, before)| node.stdout_occurrences(CHECKPOINT_MARKER) <= *before)
        {
            assert!(
                created < MAX_CHECKPOINT_STREAMS,
                "boot {}: no forced checkpoint on every voter after {created} streams",
                self.boot
            );
            let name = format!("chain-checkpoint-{}-{created}", self.boot);
            record_stream(
                &mut self.ledger,
                &clients[0],
                &name,
                build.target(self.boot, 0),
            )
            .await
            .expect("create a checkpoint stream");
            created += 1;
        }
        record_stream(
            &mut self.ledger,
            &clients[0],
            &tail_name(self.boot),
            build.target(self.boot, 0),
        )
        .await
        .expect("create the tail stream");
    }

    /// Stop every voter cleanly and check that each disk holds a checkpoint
    /// with the tail only in its WAL. When `next` is another build, its launch
    /// check must refuse the running processes first.
    async fn stop(&mut self, running: &ChainBuild, next: Option<&ChainBuild>) {
        if let Some(next) = next.filter(|next| next.release != running.release) {
            self.assert_wrong_launch_caught(running, next);
        }
        self.harness
            .stop_all_at_once()
            .await
            .expect("stop the voters");
        let tail = tail_name(self.boot);
        for (slot, node) in self.harness.all_servers().iter().enumerate() {
            assert_stopped_cleanly(node);
            check_checkpoint_and_tail(&node.data_path(), &tail, slot);
        }
        for partition in [self.origin, self.chain] {
            let copies: Vec<_> = self
                .harness
                .all_servers()
                .iter()
                .enumerate()
                .map(|(node, server)| Observation {
                    node,
                    records: stopped_records(&server.data_path(), partition),
                })
                .collect();
            self.ledger
                .reconcile(partition, self.boot, &copies)
                .unwrap_or_else(|errors| {
                    panic!(
                        "boot {}: stopped copies of {partition:?}: {errors:?}",
                        self.boot
                    )
                });
        }
    }

    /// Preflight and boot the stopped disks on `target`, then check every record.
    async fn reopen(&mut self, target: &ChainBuild) {
        self.preflight(target);
        self.boot += 1;
        self.uid = boot_voters(&mut self.harness, target, self.boot, Some(self.uid)).await;
        self.verify(target).await;
    }

    fn back_up(&self) -> Backup {
        let root = self.harness.test_dir().join("backup-revision-15");
        fs::create_dir(&root).expect("create the backup directory");
        let digests = self
            .harness
            .all_servers()
            .iter()
            .map(|node| {
                let copy = root.join(slot_directory(node));
                copy_directory(&node.data_path(), &copy);
                let digest = file_digests(&copy);
                assert_eq!(digest, file_digests(&node.data_path()), "a partial backup");
                digest
            })
            .collect();
        println!("chain backup: copied the three stopped revision 15 disks");
        Backup {
            root,
            digests,
            ledger: self.ledger.clone(),
        }
    }

    /// Move the later disks away, boot a copy of the revision 15 backup on
    /// revision 15 and show that its next writes reuse offsets of the later
    /// branch with other payloads.
    async fn restore(&mut self, backup: &Backup, revision_15: &ChainBuild) {
        let later = self.harness.test_dir().join("later-branch");
        fs::create_dir(&later).expect("create the isolation directory");
        let mut later_digests = Vec::new();
        for node in self.harness.all_servers() {
            let isolated = later.join(slot_directory(node));
            fs::rename(node.data_path(), &isolated).expect("isolate a later disk");
            later_digests.push(file_digests(&isolated));
        }
        for (slot, node) in self.harness.all_servers().iter().enumerate() {
            let copy = backup.root.join(slot_directory(node));
            assert_eq!(
                file_digests(&copy),
                backup.digests[slot],
                "the backup changed"
            );
            copy_directory(&copy, &node.data_path());
        }
        let later_ledger = std::mem::replace(&mut self.ledger, backup.ledger.fork(RESTORED_BRANCH));
        let end = self
            .ledger
            .next_offset(self.chain)
            .expect("a settled backup");
        self.reopen(revision_15).await;
        println!(
            "chain restore: isolated the later disks and booted the revision 15 backup, which ends before offset {end}"
        );
        self.write_epoch(revision_15, false).await;
        self.verify(revision_15).await;
        let after = self
            .ledger
            .next_offset(self.chain)
            .expect("a settled branch");
        let reused: Vec<u64> = (end..after).collect();
        assert_eq!(reused.len(), VOTERS, "one restored append per entry node");
        let divergent: Vec<u64> = self
            .ledger
            .divergence(&later_ledger, self.chain)
            .into_iter()
            .map(|divergence| divergence.offset)
            .collect();
        assert_eq!(
            divergent, reused,
            "the restored writes must reuse the later offsets"
        );
        println!(
            "chain divergence: the restored branch wrote offsets {reused:?} with other payloads than the later branch"
        );
        println!("chain ledger of the later branch: {later_ledger}");
        println!("chain ledger of the restored branch: {}", self.ledger);
        self.stop(revision_15, None).await;
        for (slot, node) in self.harness.all_servers().iter().enumerate() {
            let directory = slot_directory(node);
            assert_eq!(
                file_digests(&backup.root.join(&directory)),
                backup.digests[slot]
            );
            assert_eq!(file_digests(&later.join(&directory)), later_digests[slot]);
        }
    }

    fn assert_wrong_launch_caught(&self, running: &ChainBuild, next: &ChainBuild) {
        let foreign_config = LaunchIdentity {
            executable: running.launch.executable.clone(),
            config: next.launch.config.clone(),
        };
        for (slot, node) in self.harness.all_servers().iter().enumerate() {
            running.launch.check(node).unwrap_or_else(|mismatch| {
                panic!("slot {slot} does not run {}: {mismatch}", running.release)
            });
            assert!(
                matches!(
                    next.launch.check(node),
                    Err(LaunchMismatch::Executable { .. })
                ),
                "slot {slot}: the {} executable check accepted a {} process",
                next.release,
                running.release
            );
            assert!(
                matches!(
                    foreign_config.check(node),
                    Err(LaunchMismatch::Configuration { .. })
                ),
                "slot {slot}: the configuration check accepted the {} configuration",
                next.release
            );
        }
        println!(
            "chain wrong launch: {} processes report {}, fail the {} executable check and fail the configuration check with its configuration",
            running.release, running.version, next.release
        );
    }

    /// Refuse a roster only the target configuration lists, then pass, both
    /// without changing a file of the stopped disk.
    fn preflight(&mut self, target: &ChainBuild) {
        target.select(&mut self.harness);
        for (slot, node) in self.harness.all_servers().iter().enumerate() {
            let before = file_digests(&node.data_path());
            let report = assert_storage_preflight(&target.build, node, slot);
            if matches!(target.release, Release::Revision23 | Release::Candidate) {
                assert!(
                    report.lines().any(|line| line == "Awaiting history: 0."),
                    "slot {slot}: {report}"
                );
            }
            assert_eq!(
                file_digests(&node.data_path()),
                before,
                "the {} preflight changed slot {slot}",
                target.release
            );
        }
        println!(
            "chain preflight on {} after boot {}: refused the target-only roster by the superblock replica count check and passed on every slot without changing a file",
            target.release, self.boot
        );
    }

    /// Check every record, header, offset and stored position from each entry node.
    async fn verify(&mut self, build: &ChainBuild) {
        let clients = self.clients().await;
        let origin = self.settle(self.origin, &clients).await;
        let chain = self.settle(self.chain, &clients).await;
        let mut streams = 0;
        for (node, client) in clients.iter().enumerate() {
            for (partition, stream_name, topic_name) in [
                (self.origin, ORIGIN_STREAM, ORIGIN_TOPIC),
                (self.chain, CHAIN_STREAM, CHAIN_TOPIC),
            ] {
                self.check_stored_offset(client, node, partition).await;
                self.check_lookups(client, node, partition, (stream_name, topic_name))
                    .await;
            }
            self.check_positions(client, node, &chain[node].records)
                .await;
            streams = self.check_streams(client, node).await;
        }
        println!(
            "chain boot {} on {}: three entry nodes served {} chain records and {} untouched origin records with their headers, stored offsets {:?} and {:?}, and {streams} streams",
            self.boot,
            build.release,
            chain[0].records.len(),
            origin[0].records.len(),
            self.ledger.stored_offset(self.chain, CONSUMER_ID),
            self.ledger.stored_offset(self.origin, CONSUMER_ID),
        );
    }

    /// Read `partition` from every entry node until all agree with the
    /// ledger, then settle the unknown effects they agree on.
    async fn settle(
        &mut self,
        partition: PartitionKey,
        clients: &[IggyClient],
    ) -> Vec<Observation> {
        let deadline = Instant::now() + DEADLINE;
        loop {
            let mut observations = Vec::with_capacity(VOTERS);
            let mut failure = None;
            for (node, client) in clients.iter().enumerate() {
                match read_partition(client, partition).await {
                    Ok(records) => observations.push(Observation { node, records }),
                    Err(error) => failure = Some((node, error)),
                }
            }
            if let Some((node, error)) = failure {
                assert!(
                    Instant::now() < deadline,
                    "boot {}: slot {node} cannot read {partition:?}: {error}",
                    self.boot
                );
                sleep(POLL_INTERVAL).await;
                continue;
            }
            match self.ledger.reconcile(partition, self.boot, &observations) {
                Ok(reconciliation) => {
                    self.ledger.resolve(reconciliation);
                    return observations;
                }
                Err(mismatches) => {
                    assert!(
                        mismatches.iter().all(Mismatch::is_lag) && Instant::now() < deadline,
                        "boot {}: {partition:?} contradicts the ledger: {mismatches:#?}",
                        self.boot
                    );
                    sleep(POLL_INTERVAL).await;
                }
            }
        }
    }

    async fn check_stored_offset(&self, client: &IggyClient, node: usize, partition: PartitionKey) {
        let expected = match self.ledger.stored_offset(partition, CONSUMER_ID) {
            StoredOffset::At(offset) => Some(offset),
            StoredOffset::Never => None,
            open @ StoredOffset::Open { .. } => panic!("an unsettled store: {open:?}"),
        };
        let (stream, topic) = identifiers(partition);
        let deadline = Instant::now() + DEADLINE;
        loop {
            let observed = client
                .get_consumer_offset(&self.consumer, &stream, &topic, Some(partition.partition))
                .await
                .map(|offset| offset.map(|offset| offset.stored_offset));
            if observed
                .as_ref()
                .is_ok_and(|observed| *observed == expected)
            {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "boot {}: slot {node} stores {observed:?} for {partition:?}, the ledger {expected:?}",
                self.boot
            );
            sleep(POLL_INTERVAL).await;
        }
    }

    /// Named and numeric lookups name the same topic with the original members.
    async fn check_lookups(
        &self,
        client: &IggyClient,
        node: usize,
        partition: PartitionKey,
        (stream_name, topic_name): (&str, &str),
    ) {
        let named = client
            .get_topic(
                &Identifier::named(stream_name).expect("stream name"),
                &Identifier::named(topic_name).expect("topic name"),
            )
            .await
            .expect("read the topic by name")
            .expect("the topic exists");
        let (stream, topic) = identifiers(partition);
        let numeric = client
            .get_topic(&stream, &topic)
            .await
            .expect("read the topic by id")
            .expect("the topic exists");
        let members = |details: &TopicDetails| -> Vec<Vec<u8>> {
            details
                .partitions
                .iter()
                .map(|partition| partition.members.clone())
                .collect()
        };
        for details in [&named, &numeric] {
            assert_eq!(
                (details.id, details.name.as_str(), members(details)),
                (
                    partition.topic,
                    topic_name,
                    self.members[&partition].clone()
                ),
                "boot {}: slot {node} reports another {topic_name}",
                self.boot
            );
        }
    }

    /// The next poll of the consumer and a timestamp seek return the records
    /// the ledger and this node's own read place there.
    async fn check_positions(&self, client: &IggyClient, node: usize, records: &[ObservedRecord]) {
        let StoredOffset::At(stored) = self.ledger.stored_offset(self.chain, CONSUMER_ID) else {
            panic!("the chain consumer stores an offset in every epoch");
        };
        let (stream, topic) = identifiers(self.chain);
        let options = PollOptions {
            count: 1,
            ..PollOptions::default()
        };
        let next = client
            .poll_messages(
                &stream,
                &topic,
                PARTITION_ID,
                &self.consumer,
                &PollingStrategy::next(),
                options,
            )
            .await
            .expect("poll the next record");
        let expected = self.ledger.record_at(self.chain, stored + 1);
        assert_eq!(
            next.messages
                .first()
                .map(|message| (message.header.offset, message.payload.to_vec())),
            expected.map(|record| (stored + 1, record.payload.to_vec())),
            "boot {}: slot {node} next poll after stored offset {stored}",
            self.boot
        );
        let sought = &records[records.len() / 2];
        let seek = client
            .poll_messages(
                &stream,
                &topic,
                PARTITION_ID,
                &Consumer::default(),
                &PollingStrategy::timestamp(IggyTimestamp::from(sought.timestamp)),
                options,
            )
            .await
            .expect("seek by timestamp");
        let first_at_or_after = records
            .iter()
            .find(|record| record.timestamp >= sought.timestamp)
            .map(|record| record.offset);
        assert_eq!(
            seek.messages.first().map(|message| message.header.offset),
            first_at_or_after,
            "boot {}: slot {node} timestamp seek to {}",
            self.boot,
            sought.timestamp
        );
    }

    async fn check_streams(&self, client: &IggyClient, node: usize) -> usize {
        let expectation = self.ledger.streams();
        let deadline = Instant::now() + DEADLINE;
        loop {
            let observed: BTreeSet<String> = client
                .get_streams()
                .await
                .expect("list the streams")
                .into_iter()
                .map(|stream| stream.name)
                .collect();
            if expectation.present.is_subset(&observed)
                && observed
                    .difference(&expectation.present)
                    .all(|name| expectation.open.contains(name))
            {
                return observed.len();
            }
            assert!(
                Instant::now() < deadline,
                "boot {}: slot {node} lists {} streams, missing {:?}, unexpected {:?}",
                self.boot,
                observed.len(),
                expectation
                    .present
                    .difference(&observed)
                    .collect::<Vec<_>>(),
                observed
                    .difference(&expectation.present)
                    .collect::<Vec<_>>()
            );
            sleep(POLL_INTERVAL).await;
        }
    }

    async fn append(
        &mut self,
        client: &IggyClient,
        partition: PartitionKey,
        build: &ChainBuild,
        entry: usize,
        payload: String,
    ) -> u64 {
        let expected = self
            .ledger
            .next_offset(partition)
            .expect("every earlier effect is settled before an append");
        let headers = record_headers(build.release, self.boot, entry);
        let id = self.ledger.submit(
            Effect::Append {
                partition,
                payload: payload.clone().into_bytes(),
                headers: headers.clone(),
            },
            build.target(self.boot, entry),
        );
        let (stream, topic) = identifiers(partition);
        let partitioning = Partitioning::partition_id(partition.partition);
        let deadline = Instant::now() + DEADLINE;
        let response = loop {
            let mut messages = vec![chain_message(&payload, &headers)];
            match client
                .send_messages(&stream, &topic, &partitioning, &mut messages)
                .await
            {
                Err(IggyError::TransientNotAccepted) if Instant::now() < deadline => {
                    sleep(POLL_INTERVAL).await;
                }
                sent => break sent.expect("send one record"),
            }
        };
        let offset = match response.confirmations.as_slice() {
            [confirmation] if confirmation.partition_id == partition.partition => {
                confirmation.base_offset
            }
            other => panic!("one confirmation for {partition:?}, got {other:?}"),
        };
        self.ledger
            .acknowledge(id, AcknowledgementClass::from(DURABILITY), Some(offset));
        assert_eq!(
            offset, expected,
            "boot {}: the next append must land on the verified append point",
            self.boot
        );
        offset
    }

    /// Store `offset` and wait until every entry node reads it back.
    async fn store_offset(
        &mut self,
        client: &IggyClient,
        partition: PartitionKey,
        offset: u64,
        build: &ChainBuild,
    ) {
        let id = self.ledger.submit(
            Effect::StoreOffset {
                partition,
                consumer: CONSUMER_ID,
                offset,
            },
            build.target(self.boot, 0),
        );
        let (stream, topic) = identifiers(partition);
        client
            .store_consumer_offset(
                &self.consumer,
                &stream,
                &topic,
                Some(partition.partition),
                offset,
            )
            .await
            .expect("store the consumer offset");
        self.ledger
            .acknowledge(id, AcknowledgementClass::from(DURABILITY), None);
        for (node, reader) in self.clients().await.iter().enumerate() {
            self.check_stored_offset(reader, node, partition).await;
        }
    }

    /// Try to abandon the send, retaining any confirmation that wins the race.
    async fn send_without_reply(&mut self, client: &IggyClient, build: &ChainBuild) {
        let entry = VOTERS - 1;
        let payload = format!("chain boot {} reply dropped", self.boot);
        let headers = record_headers(build.release, self.boot, entry);
        let mut messages = vec![chain_message(&payload, &headers)];
        let id = self.ledger.submit(
            Effect::Append {
                partition: self.chain,
                payload: payload.into_bytes(),
                headers,
            },
            build.target(self.boot, entry),
        );
        let (stream, topic) = identifiers(self.chain);
        let partitioning = Partitioning::partition_id(PARTITION_ID);
        let sent = timeout(
            Duration::ZERO,
            client.send_messages(&stream, &topic, &partitioning, &mut messages),
        )
        .await;
        match sent {
            Ok(Ok(response)) => {
                let [confirmation] = response.confirmations.as_slice() else {
                    panic!(
                        "expected one confirmation, got {:?}",
                        response.confirmations
                    );
                };
                assert_eq!(confirmation.partition_id, PARTITION_ID);
                self.ledger.acknowledge(
                    id,
                    AcknowledgementClass::from(DURABILITY),
                    Some(confirmation.base_offset),
                );
            }
            Ok(Err(
                error @ (IggyError::TransientNotCommitted | IggyError::OperationUncertain(_)),
            )) => self.ledger.abandon(id, error.to_string()),
            Ok(Err(error)) => self.ledger.refuse(id, error.to_string()),
            Err(_) => self.ledger.abandon(
                id,
                "the client dropped the request before its reply".to_owned(),
            ),
        }
    }

    async fn clients(&self) -> Vec<IggyClient> {
        let mut clients = Vec::with_capacity(VOTERS);
        for slot in 0..VOTERS {
            clients.push(
                self.harness
                    .root_client_for_node(slot)
                    .await
                    .expect("log in to a voter"),
            );
        }
        clients
    }
}

/// The stopped revision 15 disks, copied once and never booted.
struct Backup {
    root: PathBuf,
    digests: Vec<BTreeMap<String, blake3::Hash>>,
    ledger: Ledger,
}

impl Display for Release {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Candidate => formatter.write_str("candidate"),
            Self::Revision14
            | Self::Revision15
            | Self::Revision16
            | Self::Revision17
            | Self::Revision23 => {
                write!(formatter, "revision {}", self.wire())
            }
        }
    }
}

impl Display for LaunchMismatch {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Executable { expected, running } => write!(
                formatter,
                "runs {} (device {}, inode {}), not {} (device {}, inode {})",
                running.path.display(),
                running.device,
                running.inode,
                expected.path.display(),
                expected.device,
                expected.inode
            ),
            Self::Configuration { expected, running } => write!(
                formatter,
                "reads configuration {running:?}, not {}",
                expected.display()
            ),
        }
    }
}

#[tokio::test]
#[parallel]
#[ignore = "requires revision 14, 15, 16, 17 and 23 server builds"]
async fn given_one_history_when_restarting_through_each_adjacent_revision_should_keep_every_record()
{
    restart_history(Release::Revision23).await;
}

#[tokio::test]
#[parallel]
#[ignore = "requires revision 14, 15, 16 and 17 and candidate server builds"]
async fn given_one_history_through_revision_17_when_restarting_on_the_candidate_should_keep_every_record()
 {
    restart_history(Release::Candidate).await;
}

async fn restart_history(destination: Release) {
    let builds = [
        Release::Revision14,
        Release::Revision15,
        Release::Revision16,
        Release::Revision17,
        destination,
        destination,
    ]
    .map(ChainBuild::from_env);
    for pair in builds.windows(2) {
        if pair[0].release != pair[1].release {
            pair[0].build.assert_distinct(&pair[1].build);
        }
    }
    let mut history = History::form(&builds[0]).await;
    history.write_epoch(&builds[0], true).await;
    history.verify(&builds[0]).await;
    let mut backup = None;
    for pair in builds.windows(2) {
        let (source, target) = (&pair[0], &pair[1]);
        history.stop(source, Some(target)).await;
        if source.release == Release::Revision15 {
            backup = Some(history.back_up());
        }
        history.reopen(target).await;
        history.write_epoch(target, false).await;
    }
    let last = builds.last().expect("the chain includes the destination");
    history.verify(last).await;
    history.stop(last, None).await;
    let backup = backup.expect("the stopped revision 15 disks were backed up");
    history.restore(&backup, &builds[1]).await;
}

/// Start every slot on `build`, check what each process runs and reads, and
/// return the cluster uid that every node reports after a fresh login.
async fn boot_voters(
    harness: &mut TestHarness,
    build: &ChainBuild,
    boot: u32,
    expected_uid: Option<ClusterUid>,
) -> ClusterUid {
    build.select(harness);
    harness.start().await.expect("start the voters");
    let mut uid = expected_uid;
    for slot in 0..VOTERS {
        let client = harness
            .root_client_for_node(slot)
            .await
            .expect("log in to a voter");
        let identity = client
            .get_cluster_identity()
            .await
            .expect("read the cluster identity");
        let observed = identity.cluster_uid.expect("a serving cluster has a uid");
        assert_eq!(
            *uid.get_or_insert(observed),
            observed,
            "slot {slot} on boot {boot} reports another cluster uid"
        );
    }
    let uid = uid.expect("three voters reported a uid");
    for (slot, node) in harness.all_servers().iter().enumerate() {
        build.launch.check(node).unwrap_or_else(|mismatch| {
            panic!(
                "slot {slot} on boot {boot} is not {}: {mismatch}",
                build.release
            )
        });
        let wire = build.release.wire();
        assert!(
            node.stdout_contains(&format!("replica_wire_revision={wire}")),
            "slot {slot} did not boot with replica wire revision {wire}"
        );
        println!(
            "chain boot {boot} on {}: slot {slot} ran {} with {}, replica wire revision {wire}, cluster uid {uid}",
            build.release,
            build.launch.executable.display(),
            build.launch.config.display()
        );
    }
    uid
}

async fn record_stream(
    ledger: &mut Ledger,
    client: &IggyClient,
    name: &str,
    target: TargetIncarnation,
) -> Result<(), IggyError> {
    let id = ledger.submit(
        Effect::CreateStream {
            name: name.to_owned(),
        },
        target,
    );
    match client
        .create_stream(name, &StreamCreateOptions::default())
        .await
    {
        Ok(_) => {
            ledger.acknowledge(id, AcknowledgementClass::MetadataCommit, None);
            Ok(())
        }
        Err(error) => {
            ledger.refuse(id, error.to_string());
            Err(error)
        }
    }
}

async fn topic_members(client: &IggyClient, partition: PartitionKey) -> Vec<Vec<u8>> {
    let (stream, topic) = identifiers(partition);
    let details = client
        .get_topic(&stream, &topic)
        .await
        .expect("read the topic")
        .expect("the topic exists");
    let members: Vec<Vec<u8>> = details
        .partitions
        .iter()
        .map(|partition| partition.members.clone())
        .collect();
    assert!(
        members.iter().all(|voters| voters.len() == VOTERS),
        "every partition keeps a copy on each voter: {members:?}"
    );
    members
}

async fn read_partition(
    client: &IggyClient,
    partition: PartitionKey,
) -> Result<Vec<ObservedRecord>, IggyError> {
    let (stream, topic) = identifiers(partition);
    let mut records: Vec<ObservedRecord> = Vec::new();
    loop {
        let next = records.last().map_or(0, |record| record.offset + 1);
        let polled = client
            .poll_messages(
                &stream,
                &topic,
                partition.partition,
                &Consumer::default(),
                &PollingStrategy::offset(next),
                PollOptions {
                    count: READ_BATCH,
                    ..PollOptions::default()
                },
            )
            .await?;
        if polled.messages.is_empty() {
            return Ok(records);
        }
        for message in polled.messages {
            records.push(ObservedRecord {
                offset: message.header.offset,
                timestamp: message.header.timestamp,
                headers: message.user_headers_map()?.unwrap_or_default(),
                payload: message.payload.to_vec(),
            });
        }
    }
}

fn stopped_records(root: &Path, key: PartitionKey) -> Vec<ObservedRecord> {
    let directory = root.join(format!(
        "streams/{}/topics/{}/partitions/{}",
        key.stream, key.topic, key.partition
    ));
    let reader = SegmentReader::new(root).expect("open the stopped disk");
    let segments: BTreeSet<_> = fs::read_dir(&directory)
        .unwrap_or_else(|error| panic!("{}: {error}", directory.display()))
        .map(|entry| entry.expect("segment entry").path())
        .filter(|path| disk::is_segment_log(path))
        .collect();
    let mut records = Vec::new();
    for path in segments {
        let bytes = reader.read(&path).expect("read the stopped segment");
        let mut rest = bytes.as_slice();
        while !rest.is_empty() {
            let batch = decode_batch_slice(rest)
                .unwrap_or_else(|error| panic!("{}: {error}", path.display()));
            for message in &batch {
                let headers = WireUserHeaders::from_bytes(message.user_headers.to_vec().into())
                    .expect("decode the stored headers");
                records.push(ObservedRecord {
                    offset: batch.header.base_offset + u64::from(message.header.offset_delta),
                    timestamp: batch.header.base_timestamp,
                    payload: message.payload.to_vec(),
                    headers: user_headers_from_wire(&headers).expect("read the stored headers"),
                });
            }
            rest = &rest[batch.header.total_size()..];
        }
    }
    records
}

fn check_checkpoint_and_tail(data: &Path, tail: &str, slot: usize) {
    let metadata = data.join("metadata");
    assert!(
        metadata.join("snapshot.bin").is_file() && metadata.join("journal.wal").is_file(),
        "slot {slot} holds no checkpoint"
    );
    let holds_tail = |path: &Path| {
        fs::read(path)
            .expect("read a metadata file")
            .windows(tail.len())
            .any(|bytes| bytes == tail.as_bytes())
    };
    assert!(
        holds_tail(&metadata.join("journal.wal")),
        "slot {slot}: {tail} missing from the WAL"
    );
    assert!(
        !holds_tail(&metadata.join("snapshot.bin")),
        "slot {slot}: {tail} was checkpointed"
    );
    for entry in fs::read_dir(&metadata).expect("list the metadata directory") {
        let path = entry.expect("metadata entry").path();
        if path
            .file_name()
            .is_some_and(|name| name.to_string_lossy().starts_with("streams-"))
        {
            assert!(
                !holds_tail(&path),
                "slot {slot}: {tail} reached a checkpoint segment"
            );
        }
    }
}

/// A digest of every regular file under `root`, keyed by its relative path.
fn file_digests(root: &Path) -> BTreeMap<String, blake3::Hash> {
    let mut digests = BTreeMap::new();
    let mut pending = vec![root.to_owned()];
    while let Some(directory) = pending.pop() {
        for entry in fs::read_dir(&directory).expect("list a disk directory") {
            let path = entry.expect("disk entry").path();
            if path.is_dir() {
                pending.push(path);
            } else {
                let relative = path
                    .strip_prefix(root)
                    .expect("a path under the root")
                    .display()
                    .to_string();
                let file = fs::File::open(&path).expect("open a disk file");
                let mut hasher = blake3::Hasher::new();
                let _: &mut blake3::Hasher = hasher.update_reader(file).expect("read a disk file");
                let _: Option<blake3::Hash> = digests.insert(relative, hasher.finalize());
            }
        }
    }
    digests
}

fn process_environment(pid: u32) -> HashMap<String, String> {
    fs::read(format!("/proc/{pid}/environ"))
        .expect("read the process environment")
        .split(|byte| *byte == 0)
        .filter_map(|entry| {
            let (key, value) = std::str::from_utf8(entry).ok()?.split_once('=')?;
            Some((key.to_owned(), value.to_owned()))
        })
        .collect()
}

fn record_headers(release: Release, boot: u32, entry: usize) -> UserHeaders {
    [
        ("release", release.to_string()),
        ("boot", boot.to_string()),
        ("entry-node", entry.to_string()),
    ]
    .into_iter()
    .map(|(key, value)| {
        (
            HeaderKey::try_from(key).expect("header key"),
            HeaderValue::try_from(value).expect("header value"),
        )
    })
    .collect()
}

fn chain_message(payload: &str, headers: &UserHeaders) -> IggyMessage {
    IggyMessage::builder()
        .payload(payload.as_bytes().to_vec().into())
        .user_headers(headers.clone())
        .build()
        .expect("build a record")
}

fn identifiers(partition: PartitionKey) -> (Identifier, Identifier) {
    (
        Identifier::numeric(partition.stream).expect("stream id"),
        Identifier::numeric(partition.topic).expect("topic id"),
    )
}

fn slot_directory(node: &ServerHandle) -> PathBuf {
    PathBuf::from(node.data_path().file_name().expect("a data directory name"))
}

fn tail_name(boot: u32) -> String {
    format!("chain-tail-boot-{boot}")
}
