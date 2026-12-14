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

use super::*;

const DEFERRED_PENDING_METRIC: &str = "deferred_poll_pending";

const DEFERRED_DELIVERY_BUDGET: Duration = Duration::from_secs(5);

#[iggy_harness(cluster_nodes = 3, server(sharding.cpu_allocation = "2"))]
async fn given_concurrent_creates_when_growing_partitions_should_spread_and_serve_every_partition(
    harness: &mut TestHarness,
) {
    const FIRST_TOPIC: &str = "spread-first";
    const SECOND_TOPIC: &str = "spread-second";
    const THIRD_TOPIC: &str = "spread-third";
    const INITIAL_PARTITIONS: u32 = 3;
    const ADDED_PARTITIONS: u32 = 3;
    const SECOND_PARTITIONS: u32 = 2;
    const THIRD_PARTITIONS: u32 = 4;

    let first = connect_without_login(harness.node(0).tcp_addr().unwrap()).await;
    first
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    let second = connect_without_login(harness.node(0).tcp_addr().unwrap()).await;
    second
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    first
        .create_stream(STREAM_NAME, &StreamCreateOptions::default())
        .await
        .unwrap();
    let stream = Identifier::named(STREAM_NAME).unwrap();
    let options = TopicCreateOptions {
        partitions_count: Some(INITIAL_PARTITIONS),
        durability: Durability::Persisted,
        message_expiry: Some(IggyExpiry::NeverExpire),
        ..TopicCreateOptions::default()
    };
    first
        .create_topic(&stream, FIRST_TOPIC, &options)
        .await
        .unwrap();
    let first_topic = Identifier::named(FIRST_TOPIC).unwrap();
    for partition_id in 0..INITIAL_PARTITIONS {
        let route = partition_route(&first, &stream, &first_topic, partition_id).await;
        assert_eq!(u32::from(route.primary_replica), partition_id);
        assert_eq!(route.view, partition_id);
    }

    let second_options = TopicCreateOptions {
        partitions_count: Some(SECOND_PARTITIONS),
        ..options.clone()
    };
    let third_options = TopicCreateOptions {
        partitions_count: Some(THIRD_PARTITIONS),
        ..options
    };
    let (second_result, third_result) = futures::join!(
        first.create_topic(&stream, SECOND_TOPIC, &second_options),
        second.create_topic(&stream, THIRD_TOPIC, &third_options),
    );
    second_result.unwrap();
    third_result.unwrap();
    let mut topics = [
        (FIRST_TOPIC, INITIAL_PARTITIONS),
        (SECOND_TOPIC, SECOND_PARTITIONS),
        (THIRD_TOPIC, THIRD_PARTITIONS),
    ];
    assert_initial_spread(&first, &stream, &topics, harness.cluster_size()).await;
    first
        .create_partitions(&stream, &first_topic, ADDED_PARTITIONS)
        .await
        .unwrap();
    topics[0].1 += ADDED_PARTITIONS;
    assert_initial_spread(&first, &stream, &topics, harness.cluster_size()).await;

    let mut original_routes = Vec::new();
    for (name, count) in topics {
        let topic = Identifier::named(name).unwrap();
        for partition_id in 0..count {
            let route = partition_route(&first, &stream, &topic, partition_id).await;
            original_routes.push((name, partition_id, route));
            let payload = format!("{name}-{partition_id}");
            let mut messages = vec![message(&payload)];
            first
                .send_messages(
                    &stream,
                    &topic,
                    &Partitioning::partition_id(partition_id),
                    &mut messages,
                )
                .await
                .unwrap();
            assert_partition_payload(&second, &stream, &topic, partition_id, &payload).await;
        }
    }
    drop(first);
    drop(second);
    for node in 0..harness.cluster_size() {
        harness.stop_node(node).unwrap();
    }
    for node in 0..harness.cluster_size() {
        harness.restart_node(node).unwrap();
    }
    let recovered = connect_without_login(harness.node(0).tcp_addr().unwrap()).await;
    recovered
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    for (name, partition_id, original) in original_routes {
        let topic = Identifier::named(name).unwrap();
        let route = partition_route(&recovered, &stream, &topic, partition_id).await;
        assert_eq!(route.incarnation, original.incarnation);
        assert_eq!(route.partitions_count, original.partitions_count);
        assert!(route.view >= original.view, "{name}/{partition_id}");
        let payload = format!("{name}-{partition_id}");
        assert_partition_payload(&recovered, &stream, &topic, partition_id, &payload).await;
    }
}

async fn assert_initial_spread(
    client: &TcpClient,
    stream: &Identifier,
    topics: &[(&str, u32)],
    replicas: usize,
) {
    let mut primary_counts = vec![0_u32; replicas];
    for &(name, count) in topics {
        let topic = Identifier::named(name).unwrap();
        for partition_id in 0..count {
            let route = partition_route(client, stream, &topic, partition_id).await;
            assert_eq!(route.view, u32::from(route.primary_replica));
            primary_counts[usize::from(route.primary_replica)] += 1;
        }
    }
    let total: u32 = topics.iter().map(|(_, count)| count).sum();
    assert_eq!(
        primary_counts,
        vec![total / u32::try_from(replicas).unwrap(); replicas],
        "create batches and growth must count already admitted assignments"
    );
}

/// A node that stops gracefully gives its partition primaries to the nodes
/// that stay, so no partition waits for a heartbeat timeout to get a primary.
#[iggy_harness(cluster_nodes = 3)]
async fn given_spread_primaries_when_a_node_stops_gracefully_should_hand_off_its_primaries(
    harness: &mut TestHarness,
) {
    const TOPIC_COUNT: usize = 6;
    /// A metadata backup, so the session of the client on node 0 stays.
    const LEAVING_NODE: usize = 2;
    const PHASES: [&str; 2] = ["before-stop", "after-stop"];
    /// Logged by each shard of a node that ended its handoff.
    const HANDOFF_MARKER: &str = "ended the primary handoff of this shard before shutdown";
    const ROUTE_POLL: Duration = Duration::from_millis(20);

    let client = connect_without_login(harness.node(0).tcp_addr().unwrap()).await;
    client
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    client
        .create_stream(STREAM_NAME, &StreamCreateOptions::default())
        .await
        .unwrap();
    let stream = Identifier::named(STREAM_NAME).unwrap();
    let options = TopicCreateOptions {
        partitions_count: Some(1),
        durability: Durability::Persisted,
        message_expiry: Some(IggyExpiry::NeverExpire),
        ..TopicCreateOptions::default()
    };
    let mut topics = Vec::with_capacity(TOPIC_COUNT);
    for index in 0..TOPIC_COUNT {
        let name = format!("handoff-{index}");
        client.create_topic(&stream, &name, &options).await.unwrap();
        topics.push(Identifier::named(&name).unwrap());
    }
    append_and_assert_partition_sentinels(&client, &stream, &topics, &PHASES[..1]).await;
    let mut led = Vec::new();
    for topic in &topics {
        let route = partition_route(&client, &stream, topic, PARTITION_ID).await;
        if usize::from(route.primary_replica) == LEAVING_NODE {
            led.push(topic);
        }
    }
    assert!(
        !led.is_empty(),
        "node {LEAVING_NODE} must lead a partition before it stops"
    );

    let stop_started = Instant::now();
    harness.stop_node(LEAVING_NODE).unwrap();
    let stop = harness.node(LEAVING_NODE).last_stop().unwrap();
    assert!(
        !stop.killed_after_timeout,
        "the handoff must end inside the stop grace: {stop:?}"
    );
    assert!(harness.node(LEAVING_NODE).stdout_contains(HANDOFF_MARKER));
    for topic in led {
        loop {
            let route = partition_route(&client, &stream, topic, PARTITION_ID).await;
            if usize::from(route.primary_replica) != LEAVING_NODE {
                break;
            }
            assert!(
                stop_started.elapsed() < HEARTBEAT_TIMEOUT,
                "{topic} still names the stopped node its primary, so only an election can move it"
            );
            sleep(ROUTE_POLL).await;
        }
    }
    assert!(
        stop_started.elapsed() < HEARTBEAT_TIMEOUT,
        "the primaries moved only after a heartbeat timeout"
    );
    append_and_assert_partition_sentinels(&client, &stream, &topics, &PHASES).await;
}

#[iggy_harness(
    cluster_nodes = 3,
    test_client_transport = [Tcp, WebSocket, Quic, Http],
    server(
        http.jwt.encoding_secret = "0123456789abcdef0123456789abcdef",
        http.jwt.decoding_secret = "0123456789abcdef0123456789abcdef"
    )
)]
async fn given_spread_primaries_when_polling_deferred_should_wake_each_partition_independently(
    harness: &TestHarness,
) {
    let (client, stream, topic, observers) =
        spread_deferred_topic(harness, "deferred-spread").await;
    let producer = harness.root_client().await.unwrap();
    let consumer = Consumer::default();
    let strategy = PollingStrategy::next();
    let mut polls: FuturesUnordered<_> = (0..SPREAD_PARTITIONS)
        .map(|partition| {
            client.poll_messages(
                &stream,
                &topic,
                partition,
                &consumer,
                &strategy,
                PollOptions {
                    count: 2,
                    min_count: 2,
                    commit: CommitPolicy::OnRead,
                    ..deferred_test_options()
                },
            )
        })
        .collect();
    tokio::select! {
        result = polls.next() => panic!("empty partition completed before publication: {result:?}"),
        () = wait_for_deferred_pending(&observers, 1) => {}
    }
    client
        .ping()
        .await
        .expect("control traffic remains available");

    for partition in (0..SPREAD_PARTITIONS).rev() {
        let payloads = [format!("{partition}-first"), format!("{partition}-second")];
        let mut messages: Vec<_> = payloads.iter().map(|payload| message(payload)).collect();
        producer
            .send_messages(
                &stream,
                &topic,
                &Partitioning::partition_id(partition),
                &mut messages,
            )
            .await
            .unwrap();
        let polled = timeout(DEFERRED_DELIVERY_BUDGET, polls.next())
            .await
            .expect("an empty partition must not delay another primary's ready poll")
            .unwrap()
            .unwrap();
        assert_eq!(polled.partition_id, partition);
        assert_eq!(polled.messages.len(), payloads.len());
        for (offset, (received, payload)) in polled.messages.iter().zip(&payloads).enumerate() {
            assert_eq!(received.header.offset, offset as u64);
            assert_eq!(received.payload.as_ref(), payload.as_bytes());
        }
        let stored = client
            .get_consumer_offset(&consumer, &stream, &topic, Some(partition))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored.stored_offset, 1);
    }
    assert!(polls.is_empty());
    wait_for_deferred_pending(&observers, 0).await;
}

#[iggy_harness(
    cluster_nodes = 3,
    test_client_transport = [Tcp, WebSocket, Quic],
    server(
        http.jwt.encoding_secret = "0123456789abcdef0123456789abcdef",
        http.jwt.decoding_secret = "0123456789abcdef0123456789abcdef"
    )
)]
async fn given_spread_primaries_when_consuming_deferred_should_route_every_group_partition(
    harness: &TestHarness,
) {
    let producer = harness.root_client().await.unwrap();
    for (stream_name, commit) in [
        ("deferred-manual", CommitPolicy::Manual),
        ("deferred-on-poll", CommitPolicy::OnRead),
    ] {
        let (client, stream, topic, observers) = spread_deferred_topic(harness, stream_name).await;
        let mut consumer = client
            .consumer_group(GROUP_NAME, stream_name, TOPIC_NAME)
            .unwrap()
            .polling_strategy(PollingStrategy::next())
            .prefetch_messages(1)
            .prefetch_bytes(deferred_test_options().max_bytes)
            .poll_options(PollOptions {
                count: 1,
                commit,
                ..deferred_test_options()
            })
            .build();
        consumer.init().await.unwrap();
        let group = Consumer::group(Identifier::named(GROUP_NAME).unwrap());
        wait_for_consumer_group_assignment(
            &client,
            &stream,
            &topic,
            &group.id,
            1,
            PRECONDITION_BUDGET,
        )
        .await;

        for offset in 0..2 {
            for partition in (0..SPREAD_PARTITIONS).rev() {
                let mut next = Box::pin(consumer.next());
                tokio::select! {
                    result = &mut next => panic!("no message was published for {stream_name}: {result:?}"),
                    () = wait_for_deferred_pending(&observers, 1) => {}
                }
                let payload = format!("{stream_name}-{partition}-{offset}");
                producer
                    .send_messages(
                        &stream,
                        &topic,
                        &Partitioning::partition_id(partition),
                        &mut [message(&payload)],
                    )
                    .await
                    .unwrap();
                let received = timeout(DEFERRED_DELIVERY_BUDGET, next)
                    .await
                    .expect("a group must receive from any ready partition primary")
                    .unwrap()
                    .unwrap();
                assert_eq!(received.partition_id, partition, "{stream_name}");
                assert_eq!(received.message.header.offset, offset, "{stream_name}");
                assert_eq!(received.message.payload.as_ref(), payload.as_bytes());
                if commit == CommitPolicy::Manual {
                    let stored = client
                        .get_consumer_offset(&group, &stream, &topic, Some(partition))
                        .await
                        .unwrap();
                    assert_eq!(
                        stored.map(|stored| stored.stored_offset),
                        offset.checked_sub(1)
                    );
                    consumer
                        .store_offset(offset, Some(partition))
                        .await
                        .unwrap();
                }
                let stored = client
                    .get_consumer_offset(&group, &stream, &topic, Some(partition))
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(stored.stored_offset, offset, "{stream_name}/{partition}");
            }
        }
        consumer.shutdown().await.unwrap();
        wait_for_deferred_pending(&observers, 0).await;
    }
}

fn deferred_test_options() -> PollOptions {
    PollOptions::wait(Duration::from_secs(30).into())
}

async fn spread_deferred_topic(
    harness: &TestHarness,
    stream_name: &str,
) -> (IggyClient, Identifier, Identifier, Vec<HttpClient>) {
    let client = harness.root_client().await.unwrap();
    client
        .create_stream(stream_name, &StreamCreateOptions::default())
        .await
        .unwrap();
    let stream = Identifier::named(stream_name).unwrap();
    let topic = Identifier::named(TOPIC_NAME).unwrap();
    client
        .create_topic(
            &stream,
            TOPIC_NAME,
            &TopicCreateOptions {
                partitions_count: Some(SPREAD_PARTITIONS),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let probe = connect_without_login(harness.node(0).tcp_addr().unwrap()).await;
    probe
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    assert_initial_spread(
        &probe,
        &stream,
        &[(TOPIC_NAME, SPREAD_PARTITIONS)],
        harness.cluster_size(),
    )
    .await;
    let observer = HttpClient::login_root(harness).await;
    let observers = (0..harness.cluster_size())
        .map(|node| HttpClient {
            client: observer.client.clone(),
            base_url: node_url(harness, node),
            token: observer.token.clone(),
        })
        .collect();
    (client, stream, topic, observers)
}

async fn wait_for_deferred_pending(observers: &[HttpClient], expected: u64) {
    let deadline = Instant::now() + DEFERRED_DELIVERY_BUDGET;
    loop {
        let counts = join_all(observers.iter().map(async |observer| {
            let text = metrics(observer).await;
            let values: Vec<u64> = text
                .lines()
                .filter(|line| line.starts_with(DEFERRED_PENDING_METRIC))
                .map(|line| line.rsplit_once(' ').unwrap().1.parse().unwrap())
                .collect();
            assert!(!values.is_empty(), "deferred poll metrics missing: {text}");
            values.into_iter().sum::<u64>()
        }))
        .await;
        if counts.iter().all(|count| *count == expected) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "expected {expected} pending waits on each node, got {counts:?}"
        );
        sleep(FENCE_PROBE_INTERVAL).await;
    }
}

async fn assert_partition_payload(
    client: &TcpClient,
    stream: &Identifier,
    topic: &Identifier,
    partition_id: u32,
    expected: &str,
) {
    let polled = client
        .poll_messages(
            stream,
            topic,
            partition_id,
            &Consumer::default(),
            &PollingStrategy::offset(0),
            PollOptions {
                count: 1,
                ..PollOptions::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(polled.messages.len(), 1, "{topic}/{partition_id}");
    assert_eq!(polled.messages[0].payload.as_ref(), expected.as_bytes());
}
