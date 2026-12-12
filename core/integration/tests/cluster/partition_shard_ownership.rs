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

use crate::server::http_client::HttpClient;
use iggy::prelude::*;
use integration::harness::TestHarness;
use integration::iggy_harness;
use std::str::FromStr;
use std::time::Duration;

#[iggy_harness(
    cluster_nodes = 1,
    server(
        sharding.cpu_allocation = "4",
        cluster.coordinator.skip_shard_zero_for_partitions = ["false", "true"]
    )
)]
async fn given_four_partitions_when_restarting_should_serve_each_on_its_assigned_shard(
    harness: &mut TestHarness,
) {
    let client = harness.tcp_root_client().await.unwrap();
    let stream = client
        .create_stream("placement", &StreamCreateOptions::default())
        .await
        .unwrap();
    assert_eq!(stream.id, 0);
    let stream = Identifier::numeric(stream.id).unwrap();
    let topic = client
        .create_topic(
            &stream,
            "placement",
            &TopicCreateOptions {
                partitions_count: Some(4),
                durability: Durability::Persisted,
                ..TopicCreateOptions::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(topic.id, 0);
    let topic = Identifier::numeric(topic.id).unwrap();

    let owners = match harness
        .server()
        .env("IGGY_CLUSTER_COORDINATOR_SKIP_SHARD_ZERO_FOR_PARTITIONS")
    {
        Some("false") => [1, 2, 3, 0],
        Some("true") => [2, 3, 1, 3],
        other => panic!("missing placement under test: {other:?}"),
    };
    assert_serving_owners(harness, &client, &stream, &topic, owners, 0).await;
    for partition in 0..4 {
        let mut messages = vec![IggyMessage::from_str(&format!("partition-{partition}")).unwrap()];
        client
            .send_messages(
                &stream,
                &topic,
                &Partitioning::partition_id(partition),
                &mut messages,
            )
            .await
            .unwrap();
    }
    drop(client);
    harness.restart_cluster().await.unwrap();
    let client = harness.tcp_root_client().await.unwrap();
    assert_serving_owners(harness, &client, &stream, &topic, owners, 1).await;
    for partition in 0..4 {
        let polled = client
            .poll_messages(
                &stream,
                &topic,
                partition,
                &Consumer::default(),
                &PollingStrategy::offset(0),
                PollOptions::default(),
            )
            .await
            .unwrap();
        assert_eq!(polled.messages.len(), 1);
        assert_eq!(
            polled.messages[0].payload.as_ref(),
            format!("partition-{partition}").as_bytes()
        );
    }
}

async fn assert_serving_owners(
    harness: &TestHarness,
    client: &IggyClient,
    stream: &Identifier,
    topic: &Identifier,
    owners: [usize; 4],
    next_offset: u64,
) {
    let http = HttpClient::login_root(harness).await;
    for (partition, owner) in owners.into_iter().enumerate() {
        assert_serving_owner(
            &http,
            client,
            stream,
            topic,
            u32::try_from(partition).unwrap(),
            next_offset,
            owner,
        )
        .await;
    }
}

pub(super) async fn assert_serving_owner(
    http: &HttpClient,
    client: &IggyClient,
    stream: &Identifier,
    topic: &Identifier,
    partition: u32,
    next_offset: u64,
    owner: usize,
) {
    let mut expected = expired_polls(http).await;
    let result = client
        .poll_messages(
            stream,
            topic,
            partition,
            &Consumer::default(),
            &PollingStrategy::offset(next_offset),
            PollOptions::wait(Duration::from_millis(100).into()),
        )
        .await
        .unwrap();
    assert_eq!(result.messages, [] as [IggyMessage; 0]);
    // The shard that serves the waiter increments this counter before it replies.
    expected[owner] += 1;
    assert_eq!(
        expired_polls(http).await,
        expected,
        "physical owner of partition {partition}"
    );
}

async fn expired_polls(http: &HttpClient) -> [u64; 4] {
    let metrics = http
        .get("/metrics")
        .await
        .error_for_status()
        .unwrap()
        .text()
        .await
        .unwrap();
    std::array::from_fn(|shard| {
        let prefix = format!("deferred_poll_expired_total{{shard=\"{shard}\"}} ");
        metrics
            .lines()
            .find_map(|line| line.strip_prefix(&prefix)?.parse().ok())
            .expect("per-shard expired poll counter")
    })
}
