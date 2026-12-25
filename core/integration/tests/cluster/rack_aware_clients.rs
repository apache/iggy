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

//! A client with a rack reads from the in-sync replica in its rack and sends
//! its balanced messages to the partitions whose primary is in it.

use iggy::prelude::*;
use integration::harness::{
    TestHarness, TestServerConfig, fetch_sections, partition_primary, wait_for_topic,
};
use serial_test::parallel;
use std::collections::HashMap;
use std::time::Duration;
use tokio::time::{Instant, sleep};

use crate::server::http_client::{HttpClient, node_url};

const NODES: usize = 3;
const STREAM: &str = "rack-stream";
const TOPIC: &str = "rack-topic";
const MESSAGES: u32 = 20;
/// A backup applies the commits that follow the last prepare it got a
/// moment later, so a read from it can see fewer messages at first.
const READ_BUDGET: Duration = Duration::from_secs(10);
const READ_PAUSE: Duration = Duration::from_millis(100);

#[tokio::test(flavor = "multi_thread")]
#[parallel]
async fn given_a_client_in_the_rack_of_a_backup_when_reading_offsets_should_read_the_same_messages_from_it()
 {
    let harness = racked_cluster().await;
    let root = harness.tcp_root_client().await.expect("root client");
    let (stream, topic) = create_topic(&root, 1).await;
    for index in 0..MESSAGES {
        send(
            &root,
            &stream,
            &topic,
            &Partitioning::partition_id(0),
            index,
        )
        .await;
    }
    let primary = usize::from(
        partition_primary(&root, &stream, &topic, 0)
            .await
            .expect("primary of partition 0"),
    );
    let backup = (0..NODES).find(|node| *node != primary).unwrap();
    // A client keeps the in-sync replicas it looked up for 30 seconds, and a
    // new partition has none until its primary reports them.
    let backup_id = u8::try_from(backup).expect("node id");
    let details = wait_for_topic(&root, &stream, &topic, READ_BUDGET, |details| {
        details.partitions[0].in_sync_members.contains(&backup_id)
    })
    .await;
    assert!(
        details.partitions[0].in_sync_members.contains(&backup_id),
        "the backup was not reported in sync within {READ_BUDGET:?}"
    );
    let client = rack_client(&harness, backup).await;

    // The first read learns the route of the partition from its primary.
    let first = read_all(&client, &stream, &topic).await;
    let second = read_all(&client, &stream, &topic).await;

    let expected: Vec<String> = (0..MESSAGES).map(payload).collect();
    assert_eq!(first, expected);
    assert_eq!(second, expected);
    let deadline = Instant::now() + READ_BUDGET;
    while replica_reads(&harness, backup).await == 0 {
        assert!(
            Instant::now() < deadline,
            "the backup in the rack of the client served none of the reads"
        );
        sleep(READ_PAUSE).await;
    }
    assert_eq!(replica_reads(&harness, primary).await, 0);
}

#[tokio::test(flavor = "multi_thread")]
#[parallel]
async fn given_a_client_in_the_rack_of_a_primary_when_sending_balanced_should_fill_only_its_partitions()
 {
    const PARTITIONS: u32 = 6;
    const SENDS: u32 = 60;
    let harness = racked_cluster().await;
    let root = harness.tcp_root_client().await.expect("root client");
    let (stream, topic) = create_topic(&root, PARTITIONS).await;
    let mut primaries = Vec::new();
    for partition in 0..PARTITIONS {
        let primary = partition_primary(&root, &stream, &topic, partition)
            .await
            .expect("primary");
        primaries.push(usize::from(primary));
    }
    let client = rack_client(&harness, primaries[0]).await;

    for index in 0..SENDS {
        send(&client, &stream, &topic, &Partitioning::balanced(), index).await;
    }

    // A node counts a message once it learns the commit, so its stats trail
    // the sends.
    let details = wait_for_topic(&root, &stream, &topic, READ_BUDGET, |details| {
        details.messages_count == u64::from(SENDS)
    })
    .await;
    assert_eq!(details.messages_count, u64::from(SENDS));
    for partition in details.partitions {
        let local = primaries[partition.id as usize] == primaries[0];
        // A send learns the primary of an unknown partition once.
        assert!(
            local || partition.messages_count <= 1,
            "partition {} with a primary on node {} got {} messages",
            partition.id,
            primaries[partition.id as usize],
            partition.messages_count
        );
    }
}

/// A started cluster of [`NODES`] nodes, each in a rack of its own.
async fn racked_cluster() -> TestHarness {
    let racks: HashMap<String, String> = (0..NODES)
        .map(|node| (format!("IGGY_CLUSTER_NODES_{node}_RACK"), rack(node)))
        .collect();
    let mut harness = TestHarness::builder()
        .server(TestServerConfig::builder().extra_envs(racks).build())
        .cluster_nodes(NODES)
        .build()
        .expect("build the harness");
    harness.start().await.expect("start the cluster");
    harness
}

fn rack(node: usize) -> String {
    format!("zone-{node}")
}

fn payload(index: u32) -> String {
    format!("message-{index}")
}

async fn rack_client(harness: &TestHarness, node: usize) -> IggyClient {
    harness
        .node(node)
        .tcp_client()
        .expect("TCP transport")
        .with_root_login()
        .with_client_rack(rack(node))
        .connect()
        .await
        .expect("client in the rack")
}

async fn create_topic(client: &IggyClient, partitions: u32) -> (Identifier, Identifier) {
    let stream = Identifier::named(STREAM).unwrap();
    let topic = Identifier::named(TOPIC).unwrap();
    client
        .create_stream(STREAM, &StreamCreateOptions::default())
        .await
        .expect("create stream");
    client
        .create_topic(
            &stream,
            TOPIC,
            &TopicCreateOptions {
                partitions_count: Some(partitions),
                message_expiry: Some(IggyExpiry::NeverExpire),
                ..TopicCreateOptions::default()
            },
        )
        .await
        .expect("create topic");
    (stream, topic)
}

async fn send(
    client: &IggyClient,
    stream: &Identifier,
    topic: &Identifier,
    partitioning: &Partitioning,
    index: u32,
) {
    let mut messages = vec![
        IggyMessage::builder()
            .payload(payload(index).into())
            .build()
            .expect("message"),
    ];
    client
        .send_messages(stream, topic, partitioning, &mut messages)
        .await
        .unwrap_or_else(|error| panic!("send {index}: {error}"));
}

/// The payloads of partition 0 from its first offset, read by offset until
/// all [`MESSAGES`] arrived.
async fn read_all(client: &IggyClient, stream: &Identifier, topic: &Identifier) -> Vec<String> {
    let deadline = Instant::now() + READ_BUDGET;
    let consumer = Consumer::new(Identifier::numeric(1).unwrap());
    let mut payloads = Vec::new();
    let mut offset = 0;
    while payloads.len() < MESSAGES as usize {
        assert!(
            Instant::now() < deadline,
            "read {} of {MESSAGES} messages within {READ_BUDGET:?}",
            payloads.len()
        );
        let sections = fetch_sections(
            client,
            stream,
            topic,
            &[(0, PollingStrategy::offset(offset))],
            &consumer,
            PollOptions::default(),
        )
        .await
        .expect("fetch");
        let Some(section) = sections.first().filter(|section| section.status.is_ok()) else {
            sleep(READ_PAUSE).await;
            continue;
        };
        let messages = section.decode().expect("decode").messages;
        if messages.is_empty() {
            sleep(READ_PAUSE).await;
        }
        payloads.extend(
            messages
                .iter()
                .map(|message| String::from_utf8(message.payload.to_vec()).expect("utf-8")),
        );
        offset = section.next_offset;
    }
    payloads
}

/// The fetches that `node` admitted without needing the primary, over all
/// of its shards. A shard publishes its counters on its tick, so the scrape
/// can trail the fetches.
async fn replica_reads(harness: &TestHarness, node: usize) -> u64 {
    let http = HttpClient::login_root_no_redirect(node_url(harness, node)).await;
    let metrics = http.get("/metrics").await.text().await.expect("metrics");
    metrics
        .lines()
        .filter(|line| line.starts_with("deferred_poll_replica_reads_total{"))
        .filter_map(|line| line.rsplit(' ').next()?.parse::<u64>().ok())
        .sum()
}
