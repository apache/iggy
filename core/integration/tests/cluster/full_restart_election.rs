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

use std::path::Path;
use std::str::FromStr;
use std::time::Duration;

use iggy::prelude::*;
use iggy_common::Durability;
use integration::harness::{TestHarness, disk};
use integration::iggy_harness;
use tokio::time::{Instant, sleep, timeout};

const STREAM_NAME: &str = "full-restart-election-stream";
const TOPIC_NAME: &str = "full-restart-election-topic";
const PARTITION_ID: u32 = 0;
const PAYLOAD: &str = "after-full-restart";
/// Mirrors the server's partition initialization directory under the data path.
const INITIALIZATION_DIR: &str = "partition-initialization";
/// Mirrors `partitions::CREATED_REVISION_FILE`, which the `integration` crate
/// does not depend on. A node that wrote it restarts the partition as recovered.
const CREATED_REVISION_FILE: &str = "created.revision";
/// Bounds the partition election after the restart on slow CI runners.
const CONVERGE_TIMEOUT: Duration = Duration::from_secs(60);
/// Under the SDK's own response timeout, so a stalled group fails one attempt.
const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(5);
const POLL_INTERVAL: Duration = Duration::from_millis(250);

/// Every node is killed, so no primary hands the partition off on the way
/// down and the group restarts in view 0. Each node then scans the same empty
/// persisted log, so every vote is untrusted, empty and at log view 0. Those
/// votes come from real journals and must elect a primary.
#[iggy_harness(cluster_nodes = 3)]
async fn given_a_persisted_partition_never_written_when_every_node_restarts_should_elect_and_accept_a_send(
    harness: &mut TestHarness,
) {
    let client = harness.tcp_root_client().await.expect("root client");
    client
        .create_stream(STREAM_NAME, &StreamCreateOptions::default())
        .await
        .expect("create stream");
    client
        .create_topic(
            &stream_identifier(),
            TOPIC_NAME,
            &TopicCreateOptions {
                partitions_count: Some(1),
                message_expiry: Some(IggyExpiry::NeverExpire),
                durability: Durability::Persisted,
                consumer_offset_durability: Durability::Persisted,
                ..TopicCreateOptions::default()
            },
        )
        .await
        .expect("create topic");
    drop(client);
    for node in 0..harness.cluster_size() {
        wait_until_partition_initialized(harness, node).await;
    }

    harness.kill_cluster().expect("kill every node");
    harness
        .restart_cluster()
        .await
        .expect("restart every node on its own data");

    let client = login_within(harness, CONVERGE_TIMEOUT).await;
    let offset = send_within(&client, CONVERGE_TIMEOUT).await;
    poll_within(&client, offset, CONVERGE_TIMEOUT).await;
}

fn stream_identifier() -> Identifier {
    Identifier::named(STREAM_NAME).expect("stream identifier")
}

fn topic_identifier() -> Identifier {
    Identifier::named(TOPIC_NAME).expect("topic identifier")
}

async fn wait_until_partition_initialized(harness: &TestHarness, node: usize) {
    let directory = harness.node(node).data_path().join(INITIALIZATION_DIR);
    let deadline = Instant::now() + CONVERGE_TIMEOUT;
    while disk::walk(&directory, &mut |path: &Path| {
        path.file_name()
            .is_some_and(|name| name == CREATED_REVISION_FILE)
    })
    .is_none()
    {
        assert!(
            Instant::now() < deadline,
            "node {node} did not initialize the partition within {CONVERGE_TIMEOUT:?}"
        );
        sleep(POLL_INTERVAL).await;
    }
}

async fn login_within(harness: &TestHarness, budget: Duration) -> IggyClient {
    let deadline = Instant::now() + budget;
    let mut last = String::new();
    while Instant::now() < deadline {
        match timeout(ATTEMPT_TIMEOUT, harness.tcp_root_client()).await {
            Ok(Ok(client)) => return client,
            Ok(Err(error)) => last = error.to_string(),
            Err(_) => last = format!("no login within {ATTEMPT_TIMEOUT:?}"),
        }
        sleep(POLL_INTERVAL).await;
    }
    panic!("the restarted cluster committed no login within {budget:?}: {last}");
}

/// Sends one message until the partition accepts it, returning its offset.
async fn send_within(client: &IggyClient, budget: Duration) -> u64 {
    let deadline = Instant::now() + budget;
    let mut last = String::new();
    while Instant::now() < deadline {
        let mut messages = vec![IggyMessage::from_str(PAYLOAD).expect("build message")];
        match timeout(
            ATTEMPT_TIMEOUT,
            client.send_messages(
                &stream_identifier(),
                &topic_identifier(),
                &Partitioning::partition_id(PARTITION_ID),
                &mut messages,
            ),
        )
        .await
        {
            Ok(Ok(response)) => {
                return response
                    .confirmations
                    .first()
                    .expect("the server confirms every accepted send")
                    .base_offset;
            }
            Ok(Err(error)) => last = error.to_string(),
            Err(_) => last = format!("no answer within {ATTEMPT_TIMEOUT:?}"),
        }
        sleep(POLL_INTERVAL).await;
    }
    panic!("the restarted partition accepted no send within {budget:?}: {last}");
}

async fn poll_within(client: &IggyClient, offset: u64, budget: Duration) {
    let deadline = Instant::now() + budget;
    let mut last = String::new();
    while Instant::now() < deadline {
        match timeout(
            ATTEMPT_TIMEOUT,
            client.poll_messages(
                &stream_identifier(),
                &topic_identifier(),
                PARTITION_ID,
                &Consumer::default(),
                &PollingStrategy::offset(offset),
                PollOptions {
                    count: 1,
                    ..PollOptions::default()
                },
            ),
        )
        .await
        {
            Ok(Ok(polled))
                if polled.messages.iter().any(|message| {
                    message.header.offset == offset
                        && message.payload.as_ref() == PAYLOAD.as_bytes()
                }) =>
            {
                return;
            }
            Ok(Ok(polled)) => last = format!("{} messages polled", polled.messages.len()),
            Ok(Err(error)) => last = error.to_string(),
            Err(_) => last = format!("no answer within {ATTEMPT_TIMEOUT:?}"),
        }
        sleep(POLL_INTERVAL).await;
    }
    panic!("offset {offset} did not poll back within {budget:?}: {last}");
}
