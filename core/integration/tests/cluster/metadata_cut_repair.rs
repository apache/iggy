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

//! A voter that missed a metadata voter change catches up across the cut
//! through cut repair: it pulls the ops out of its epoch one at a time from a
//! node of the newer epoch, or installs that node's snapshot when the op left
//! its WAL.

use super::common_move::create_topic;
use super::metadata_membership::{
    RECOVERY_BOUND, await_output, await_voters, bind_learner, create_stream, logged_in,
    metadata_primary, promote, remove_voter,
};
use super::placement_operations::holders_of;
use bytes::Bytes;
use iggy::prelude::*;
use iggy_binary_protocol::namespace::METADATA_GROUP;
use iggy_binary_protocol::{
    Command, GenericHeader, HEADER_SIZE, Operation, PrepareHeader, WireDecode, WireIdentifier,
};
use integration::harness::{TestHarness, TestServerConfig, resolve_config_paths};
use integration::iggy_harness;
use serial_test::parallel;
use std::collections::{BTreeSet, HashMap};
use std::fs;
use std::mem::offset_of;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::time::{Instant, sleep, timeout};

const STATIC_NODES: [u8; 3] = [0, 1, 2];
const GROWN_NODES: [u8; 5] = [0, 1, 2, 3, 4];
/// Static voters, so that removing one moves the configuration epoch.
const VOTERS: [u8; 5] = [0, 1, 2, 3, 4];
/// Enough static voters that two can be cut off and a third, which holds no
/// copy of the partition, removed while a quorum stays.
const WIDE_VOTERS: [u8; 6] = [0, 1, 2, 3, 4, 5];
const COPIES: u32 = 3;
/// With `metadata.journal_slots = 256`, a node starts a checkpoint once its
/// commit is this many ops past its last one.
const CHECKPOINT_EVERY: u64 = 128;
/// How long a client waits for a write that a primary cut off from its
/// voters journals but cannot commit.
const STRANDED_WRITE: Duration = Duration::from_secs(3);
const BUDGET: Duration = Duration::from_secs(60);
const POLL: Duration = Duration::from_millis(100);
const STREAM_NAME: &str = "metadata-cut-repair-stream";
const TOPIC_NAME: &str = "metadata-cut-repair-topic";
/// The smallest segment a topic may declare. Five messages of
/// `PAYLOAD_SIZE` fill one.
const SEGMENT_SIZE: u64 = 1024 * 1024;
const PAYLOAD_SIZE: usize = 220_000;
const MESSAGES: u32 = 11;
/// The first offsets of the segments that `MESSAGES` fill.
const SEGMENTS: [u64; 3] = [0, 5, 10];
/// How long a node's partition reconciler gets to act on its metadata.
const RECONCILE_GRACE: Duration = Duration::from_secs(5);

#[iggy_harness(
    cluster_nodes = 3,
    server(
        sharding.cpu_allocation = "0..1",
        cluster.auth.enabled = true,
        cluster.auth.shared_secret = "metadata-cut-repair-test-secret-0123456789abcdef",
        metadata.journal_slots = "256"
    )
)]
async fn given_a_voter_behind_a_checkpoint_when_the_cut_lands_above_it_should_enter_the_target_epoch(
    harness: &mut TestHarness,
) {
    let primary = metadata_primary(harness, &STATIC_NODES).await;
    let writer = logged_in(harness, usize::from(primary)).await;
    bind_learner(harness, &writer, 3).await;
    bind_learner(harness, &writer, 4).await;
    let returning = (primary + 1) % 3;
    harness
        .stop_node(usize::from(returning))
        .expect("stop a voter");
    // The donors checkpoint below the voter change and keep the ops above
    // the checkpoint, so the returning voter installs a snapshot and then
    // pulls the op right above it.
    for op in 0..CHECKPOINT_EVERY + 16 {
        create_stream(&writer, &format!("below-cut-{op}")).await;
    }
    promote(&writer, &[3, 4], primary).await;
    await_voters(&writer, &GROWN_NODES).await;
    let before = harness.node(usize::from(returning)).stdout_plain();
    harness
        .start_node(usize::from(returning))
        .expect("boot the returning voter");
    await_output(
        harness,
        returning,
        &before,
        "metadata state transfer installed",
    )
    .await;
    let entry = await_output(
        harness,
        returning,
        &before,
        "entered metadata configuration epoch",
    )
    .await;
    // The voter probes its new configuration after the entry, and it rejoins
    // once every other voter, the promoted ones too, answered that probe.
    let output = harness.node(usize::from(returning)).stdout_plain();
    let entered = output.find(&entry).expect("the entry line") + entry.len();
    await_output(harness, returning, &output[..entered], RECOVERY_BOUND).await;
    for node in [3, 4] {
        harness.stop_node(node).expect("stop a promoted voter");
    }
    create_stream(&writer, "with-the-returned-voter").await;
}

#[tokio::test(flavor = "multi_thread")]
#[parallel]
async fn given_an_old_primary_with_a_pending_prepare_when_the_voters_change_without_it_should_enter_the_target_epoch()
 {
    let withheld = Arc::new(Withheld::default());
    let mut harness = relayed_voters(&VOTERS, Arc::clone(&withheld));
    harness.start().await.expect("start the cluster");
    let old = metadata_primary(&harness, &VOTERS).await;
    let stranded = logged_in(&harness, usize::from(old)).await;
    withheld.prepares.store(true, Ordering::Release);
    let pending = timeout(
        STRANDED_WRITE,
        stranded.create_stream("never-committed", &StreamCreateOptions::default()),
    )
    .await;
    assert!(
        !matches!(pending, Ok(Ok(_))),
        "a primary without its voters committed a write"
    );
    // A refusal before the prepare leaves the old primary nothing pending.
    assert!(
        withheld.dropped_creates.load(Ordering::Acquire) > 0,
        "the old primary never prepared the create: {pending:?}"
    );
    drop(stranded);
    harness
        .isolate_node(usize::from(old))
        .expect("cut the primary off");

    let rest: Vec<u8> = VOTERS.into_iter().filter(|node| *node != old).collect();
    let primary = metadata_primary(&harness, &rest).await;
    // Only once the others left the view of the old primary: a link can still
    // forward a retransmit of its prepare that it read before the cut.
    withheld.prepares.store(false, Ordering::Release);
    let removed = rest
        .iter()
        .copied()
        .find(|node| *node != primary)
        .expect("a backup to remove");
    let writer = logged_in(&harness, usize::from(primary)).await;
    harness.node_mut(usize::from(removed)).expect_exit();
    remove_voter(&writer, removed, primary).await;
    let target: Vec<u8> = VOTERS.into_iter().filter(|node| *node != removed).collect();
    await_voters(&writer, &target).await;

    let earlier = harness.node(usize::from(old)).stdout_plain();
    harness
        .heal_node(usize::from(old))
        .expect("reconnect the old primary");
    await_output(
        &harness,
        old,
        &earlier,
        "entered metadata configuration epoch",
    )
    .await;
    let stopped = target
        .iter()
        .copied()
        .find(|node| *node != old && *node != primary)
        .expect("a voter to stop");
    harness
        .stop_node(usize::from(stopped))
        .expect("stop a voter");
    create_stream(&writer, "committed-with-the-old-primary").await;
}

#[tokio::test(flavor = "multi_thread")]
#[parallel]
async fn given_a_superseded_prepare_below_the_donor_floor_when_a_lagging_voter_asks_for_it_should_keep_its_segments()
 {
    let withheld = Arc::new(Withheld::default());
    let mut harness = relayed_voters(&WIDE_VOTERS, Arc::clone(&withheld));
    harness.start().await.expect("start the cluster");
    let old = metadata_primary(&harness, &WIDE_VOTERS).await;
    let admin = logged_in(&harness, usize::from(old)).await;
    let (stream_id, topic_id) = create_topic(
        &admin,
        STREAM_NAME,
        TOPIC_NAME,
        &TopicCreateOptions {
            partitions_count: Some(1),
            replication_factor: Some(COPIES),
            message_expiry: Some(IggyExpiry::NeverExpire),
            segment_size: Some(IggyByteSize::from(SEGMENT_SIZE)),
            messages_required_to_save: Some(1),
            durability: Durability::Persisted,
            ..TopicCreateOptions::default()
        },
    )
    .await;
    withheld
        .watched
        .set((stream_id, topic_id))
        .expect("one watched partition");
    let stream = Identifier::numeric(stream_id).expect("stream id");
    let topic = Identifier::numeric(topic_id).expect("topic id");
    for index in 0..MESSAGES {
        let payload = Bytes::from(format!("{index:04}").repeat(PAYLOAD_SIZE / 4));
        let mut messages = vec![
            IggyMessage::builder()
                .id(u128::from(index))
                .payload(payload)
                .build()
                .expect("message"),
        ];
        admin
            .send_messages(
                &stream,
                &topic,
                &Partitioning::partition_id(0),
                &mut messages,
            )
            .await
            .expect("send a message");
    }
    let directory = format!("streams/{stream_id}/topics/{topic_id}/partitions/0");
    let holders = await_holders(&harness, &directory).await;
    let lagging = holders
        .iter()
        .copied()
        .find(|node| *node != old)
        .expect("a copy off the primary");
    let sealed = await_segments(&harness, lagging, &directory).await;

    harness
        .isolate_node(usize::from(lagging))
        .expect("cut the lagging voter off");
    withheld.prepares.store(true, Ordering::Release);
    let truncation = timeout(STRANDED_WRITE, admin.delete_segments(&stream, &topic, 0, 1)).await;
    assert!(
        !matches!(truncation, Ok(Ok(()))),
        "a primary that reached no voter committed a truncation"
    );
    // A refusal before the prepare leaves nothing below the floor to serve.
    assert!(
        withheld.dropped_truncations.load(Ordering::Acquire) > 0,
        "the old primary never prepared the truncation: {truncation:?}"
    );
    drop(admin);
    harness
        .isolate_node(usize::from(old))
        .expect("cut the primary off");

    let rest: Vec<u8> = WIDE_VOTERS
        .into_iter()
        .filter(|node| *node != old && *node != lagging)
        .collect();
    let primary = metadata_primary(&harness, &rest).await;
    // Only once the others left the view of the old primary: a link can still
    // forward a retransmit of its prepare that it read before the cut.
    withheld.prepares.store(false, Ordering::Release);
    let writer = logged_in(&harness, usize::from(primary)).await;
    for op in 0..CHECKPOINT_EVERY + 16 {
        create_stream(&writer, &format!("past-the-floor-{op}")).await;
    }
    let earlier = harness.node(usize::from(old)).stdout_plain();
    harness
        .heal_node(usize::from(old))
        .expect("reconnect the old primary");
    await_output(&harness, old, &earlier, "metadata state transfer installed").await;
    let removed = rest
        .iter()
        .copied()
        .find(|node| *node != primary && !holders.contains(node))
        .expect("a backup without a copy to remove");
    harness.node_mut(usize::from(removed)).expect_exit();
    remove_voter(&writer, removed, old).await;
    let target: Vec<u8> = WIDE_VOTERS
        .into_iter()
        .filter(|node| *node != removed)
        .collect();
    await_voters(&writer, &target).await;

    let earlier = harness.node(usize::from(lagging)).stdout_plain();
    harness
        .heal_node(usize::from(lagging))
        .expect("reconnect the lagging voter");
    await_output(
        &harness,
        lagging,
        &earlier,
        "entered metadata configuration epoch",
    )
    .await;
    sleep(RECONCILE_GRACE).await;
    assert_eq!(
        segment_logs(&harness, lagging, &directory),
        sealed,
        "the lagging voter applied a truncation that never committed"
    );
}

/// The replica frames that [`relayed_voters`] holds back while a flag is set.
#[derive(Default)]
struct Withheld {
    /// Every metadata prepare.
    prepares: AtomicBool,
    /// The stream and topic ids of the partition, partition 0, whose dropped
    /// `TruncatePartition` prepares the relay counts.
    watched: OnceLock<(u32, u32)>,
    /// The `TruncatePartition` prepares of the watched partition that the
    /// relay dropped.
    dropped_truncations: AtomicUsize,
    /// The `CreateStream` prepares that the relay dropped.
    dropped_creates: AtomicUsize,
}

impl Withheld {
    fn passes(&self, frame: &[u8]) -> bool {
        let dropped = self.prepares.load(Ordering::Acquire)
            && frame[offset_of!(GenericHeader, command)] == Command::Prepare as u8
            && group_of(frame, offset_of!(PrepareHeader, group)) == Some(METADATA_GROUP);
        if dropped && self.truncates_watched(frame) {
            self.dropped_truncations.fetch_add(1, Ordering::AcqRel);
        }
        if dropped
            && frame.get(offset_of!(PrepareHeader, operation)).copied()
                == Some(Operation::CreateStream as u8)
        {
            self.dropped_creates.fetch_add(1, Ordering::AcqRel);
        }
        !dropped
    }

    /// Whether `frame` is a `TruncatePartition` prepare of the watched
    /// partition.
    fn truncates_watched(&self, frame: &[u8]) -> bool {
        let Some(&(stream_id, topic_id)) = self.watched.get() else {
            return false;
        };
        if frame.get(offset_of!(PrepareHeader, operation)).copied()
            != Some(Operation::TruncatePartition as u8)
        {
            return false;
        }
        let Some(body) = frame.get(HEADER_SIZE..) else {
            return false;
        };
        let Ok((stream, stream_len)) = WireIdentifier::decode(body) else {
            return false;
        };
        let Ok((topic, topic_len)) = WireIdentifier::decode(&body[stream_len..]) else {
            return false;
        };
        let partition_at = stream_len + topic_len;
        let partition = body
            .get(partition_at..partition_at + size_of::<u32>())
            .and_then(|bytes| bytes.try_into().ok())
            .map(u32::from_le_bytes);
        stream == WireIdentifier::numeric(stream_id)
            && topic == WireIdentifier::numeric(topic_id)
            && partition == Some(0)
    }
}

/// Static `voters` on relayed links, which drop what `withheld` names.
fn relayed_voters(voters: &[u8], withheld: Arc<Withheld>) -> TestHarness {
    let overrides = HashMap::from([
        ("sharding.cpu_allocation".to_owned(), "0..1".to_owned()),
        ("metadata.journal_slots".to_owned(), "256".to_owned()),
    ]);
    TestHarness::builder()
        .server(
            TestServerConfig::builder()
                .extra_envs(resolve_config_paths(&overrides).expect("valid server config paths"))
                .build(),
        )
        .cluster_nodes(voters.len())
        .filter_peer_frames(move |frame| withheld.passes(frame))
        .build()
        .expect("build the harness")
}

/// The consensus group that a header names at `offset`.
fn group_of(frame: &[u8], offset: usize) -> Option<u64> {
    frame
        .get(offset..offset + size_of::<u64>())
        .and_then(|bytes| bytes.try_into().ok())
        .map(u64::from_le_bytes)
}

async fn await_holders(harness: &TestHarness, directory: &str) -> BTreeSet<u8> {
    let deadline = Instant::now() + BUDGET;
    loop {
        let holders = holders_of(harness, directory);
        if holders.len() == COPIES as usize {
            return holders;
        }
        assert!(
            Instant::now() < deadline,
            "the partition lives on {holders:?}"
        );
        sleep(POLL).await;
    }
}

async fn await_segments(harness: &TestHarness, node: u8, directory: &str) -> BTreeSet<u64> {
    let expected = BTreeSet::from(SEGMENTS);
    let deadline = Instant::now() + BUDGET;
    loop {
        let held = segment_logs(harness, node, directory);
        if held == expected {
            return held;
        }
        assert!(
            Instant::now() < deadline,
            "node {node} holds the segments {held:?}, not {expected:?}"
        );
        sleep(POLL).await;
    }
}

/// The first offsets of the segments that `node` holds in `directory`.
fn segment_logs(harness: &TestHarness, node: u8, directory: &str) -> BTreeSet<u64> {
    let path = harness.node(usize::from(node)).data_path().join(directory);
    fs::read_dir(path).map_or_default(|entries| {
        entries
            .filter_map(|entry| {
                let path = entry.ok()?.path();
                if path.extension()? != "log" {
                    return None;
                }
                path.file_stem()?.to_str()?.parse().ok()
            })
            .collect()
    })
}
