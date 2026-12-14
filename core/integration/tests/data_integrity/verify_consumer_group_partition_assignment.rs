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

//! Consumer-group partition assignment specs.
//!
//! # Why most specs here ask for a 60s server heartbeat
//!
//! `run_heartbeat_verifier` evicts a connection idle past `1.2 x
//! heartbeat.interval`, and a harness client NEVER pings on its own: the SDK's
//! pinger is spawned by `IggyClient::connect`, which the harness builder does
//! not call. A spec that joins a member and then spends its setup elsewhere
//! therefore races its own subject being reaped, and the failure surfaces as a
//! short `members_count` or a `StaleClient` rather than as anything about
//! assignment. At the former 2s interval the 16-consumer spec sat 2.27s into a
//! 2.4s deadline over quic -- under 5% margin.
//!
//! `1.2 x heartbeat.interval` is also the session timeout, with or without
//! heartbeat checks. The specs that wait for a closed member's session to end
//! set a 7s interval and a 500ms `consumer_group.heartbeat_interval`, near the
//! validator's minimum, and turn the checks off so an idle open member keeps
//! its session. The two stale-client specs keep the checks on, so their
//! silent sockets lose their sessions.

use iggy::prelude::*;
use integration::harness::{GroupPoller, backup_commit_budget, wait_for_consumer_group_assignment};
use integration::iggy_harness;
use std::collections::HashSet;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use tokio::time::{Duration, Instant, sleep};

mod assignment;
mod distribution;
mod partition_changes;
mod revocation;

const STREAM_NAME: &str = "cg-partition-test-stream";
const TOPIC_NAME: &str = "cg-partition-test-topic";
const CONSUMER_GROUP_NAME: &str = "cg-partition-test-group";
const PARTITIONS_COUNT: u32 = 3;
/// Bounds [`await_members_count`], including logical-session lease expiry.
/// Specs that prove a drain or commit completes a handoff keep the default
/// `consumer_group.rebalancing_timeout`, which outlasts this bound, so the
/// deadline cannot complete the handoff for them.
const MEMBERS_CONVERGENCE_TIMEOUT: Duration = Duration::from_secs(15);
/// Bounds the removal of members whose sockets stay open and silent. At the
/// 7s heartbeat interval, the server stops renewing such a session after 8.4s
/// and ends it about 8.4s later.
const SILENT_MEMBERS_EXPIRY_TIMEOUT: Duration = Duration::from_secs(30);
const MEMBER_POLL_INTERVAL: Duration = Duration::from_millis(100);

async fn create_stale_tcp_client(server_addr: &str) -> IggyClient {
    let config = TcpClientConfig {
        server_address: server_addr.to_string(),
        heartbeat_interval: NonZeroIggyDuration::from_str("1h").unwrap(),
        reconnection: TcpClientReconnectionConfig {
            enabled: false,
            ..TcpClientReconnectionConfig::default()
        },
        nodelay: true,
        ..TcpClientConfig::default()
    };
    let client = TcpClient::create(Arc::new(config)).unwrap();
    Client::connect(&client).await.unwrap();
    IggyClient::create(ClientWrapper::Tcp(client), None, None)
}

async fn create_tcp_client(server_addr: &str) -> IggyClient {
    let config = TcpClientConfig {
        server_address: server_addr.to_string(),
        heartbeat_interval: NonZeroIggyDuration::from_str("500ms").unwrap(),
        nodelay: true,
        ..TcpClientConfig::default()
    };
    let client = TcpClient::create(Arc::new(config)).unwrap();
    Client::connect(&client).await.unwrap();
    IggyClient::create(ClientWrapper::Tcp(client), None, None)
}

fn poll_options(count: u32, commit: CommitPolicy) -> PollOptions {
    PollOptions {
        count,
        commit,
        ..PollOptions::default()
    }
}

async fn await_members_count(client: &IggyClient, expected: u32) -> ConsumerGroupDetails {
    await_members_count_within(client, expected, MEMBERS_CONVERGENCE_TIMEOUT).await
}

async fn await_members_count_within(
    client: &IggyClient,
    expected: u32,
    timeout: Duration,
) -> ConsumerGroupDetails {
    wait_for_consumer_group_assignment(
        client,
        &Identifier::named(STREAM_NAME).unwrap(),
        &Identifier::named(TOPIC_NAME).unwrap(),
        &Identifier::named(CONSUMER_GROUP_NAME).unwrap(),
        expected,
        timeout,
    )
    .await
}

async fn get_consumer_group(client: &IggyClient) -> ConsumerGroupDetails {
    client
        .get_consumer_group(
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
            &Identifier::named(CONSUMER_GROUP_NAME).unwrap(),
        )
        .await
        .unwrap()
        .expect("Failed to get consumer group")
}

fn assert_unique_partition_assignments(cg: &ConsumerGroupDetails) {
    let mut all_partitions = HashSet::new();

    for member in &cg.members {
        for &partition in &member.partitions {
            assert!(
                all_partitions.insert(partition),
                "Partition {partition} is assigned to multiple members! \
                 This means two consumers will process the same messages. \
                 Consumer group members: {:?}",
                cg.members
            );
        }
    }
}

async fn setup_stream_topic_cg(client: &IggyClient) {
    setup_stream_topic_cg_with_partitions(client, PARTITIONS_COUNT).await;
}

async fn setup_stream_topic_cg_with_partitions(client: &IggyClient, partitions: u32) {
    client
        .create_stream(STREAM_NAME, &StreamCreateOptions::default())
        .await
        .unwrap();
    client
        .create_topic(
            &Identifier::named(STREAM_NAME).unwrap(),
            TOPIC_NAME,
            &TopicCreateOptions {
                partitions_count: Some(partitions),
                message_expiry: Some(IggyExpiry::NeverExpire),
                durability: iggy::prelude::Durability::Persisted,
                consumer_offset_durability: iggy::prelude::Durability::Persisted,
                ..TopicCreateOptions::default()
            },
        )
        .await
        .unwrap();
    client
        .create_consumer_group(
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
            CONSUMER_GROUP_NAME,
        )
        .await
        .unwrap();
}

async fn send_one_message_per_partition(client: &IggyClient) {
    for partition_id in 0..PARTITIONS_COUNT {
        let message = IggyMessage::from_str(&format!("message-partition-{partition_id}")).unwrap();
        let mut messages = vec![message];
        client
            .send_messages(
                &Identifier::named(STREAM_NAME).unwrap(),
                &Identifier::named(TOPIC_NAME).unwrap(),
                &Partitioning::partition_id(partition_id),
                &mut messages,
            )
            .await
            .unwrap();
    }
}

async fn join_cg(client: &IggyClient) {
    client
        .join_consumer_group(
            &Identifier::named(STREAM_NAME).unwrap(),
            &Identifier::named(TOPIC_NAME).unwrap(),
            &Identifier::named(CONSUMER_GROUP_NAME).unwrap(),
        )
        .await
        .unwrap();
    if get_consumer_group(client).await.members_count == 1 {
        await_members_count(client, 1).await;
    }
}
