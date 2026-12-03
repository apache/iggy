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

/// How long a source primary drains a granted move before it gives the grant
/// up, as the server sets it.
const GRANT_TIMEOUT: Duration = Duration::from_secs(1);

/// The longest pause the SDK takes between two attempts of one call.
const RETRY_BACKOFF_MAX: Duration = Duration::from_secs(1);

/// A send that meets a move waits out the source's drain and a retry pause. A
/// handover that stalls ends in an election after a heartbeat timeout.
const MOVE_STALL_BOUND: Duration = GRANT_TIMEOUT
    .saturating_add(HEARTBEAT_TIMEOUT)
    .saturating_add(RETRY_BACKOFF_MAX);

/// Logged by a source primary when it hands its partition to the move target.
const TRANSFER_MARKER: &str = "rebalancing partition primary after target readiness confirmation";

const READBACK_BATCH: u32 = 1_000;

/// One producer alternates sends between partitions with primaries on
/// different nodes. No send may wait out a refusal window or sign the
/// session in again (#4436).
#[iggy_harness(cluster_nodes = 3, server(sharding.cpu_allocation = "2"))]
async fn given_partitions_on_different_primaries_when_sending_round_robin_should_keep_the_session(
    harness: &mut TestHarness,
) {
    const PARTITIONS: u32 = 3;
    const ROUND_ROBIN_SENDS: usize = 12;
    /// How long the SDK replayed a refused send before it moved the session
    /// in #4436. It did that twice per send.
    const REFUSAL_WINDOW: Duration = Duration::from_secs(2);

    let producer = connect_without_login(harness.node(0).tcp_addr().unwrap()).await;
    producer
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    producer
        .create_stream(STREAM_NAME, &StreamCreateOptions::default())
        .await
        .unwrap();
    let stream = Identifier::named(STREAM_NAME).unwrap();
    let topic = Identifier::named(TOPIC_NAME).unwrap();
    producer
        .create_topic(
            &stream,
            TOPIC_NAME,
            &TopicCreateOptions {
                partitions_count: Some(PARTITIONS),
                ..TopicCreateOptions::default()
            },
        )
        .await
        .unwrap();
    let mut primaries = Vec::new();
    for partition_id in 0..PARTITIONS {
        let route = partition_route(&producer, &stream, &topic, partition_id).await;
        primaries.push(route.primary_replica);
    }
    assert_eq!(
        primaries,
        [0, 1, 2],
        "precondition: a fresh cluster places each partition's primary on its own node"
    );

    // The first send to each partition opens the link to its primary.
    for partition_id in 0..PARTITIONS {
        producer
            .send_messages(
                &stream,
                &topic,
                &Partitioning::partition_id(partition_id),
                &mut [message("warm-up")],
            )
            .await
            .expect("warm-up send");
    }
    let identity = producer.session_identity().await.unwrap();
    let mut events = producer.subscribe_events().await;
    // A subscription starts with every event the client published before it.
    while events.try_recv().is_ok() {}

    let mut sends = Vec::with_capacity(ROUND_ROBIN_SENDS);
    for partition_id in (0..PARTITIONS).cycle().take(ROUND_ROBIN_SENDS) {
        let started = Instant::now();
        producer
            .send_messages(
                &stream,
                &topic,
                &Partitioning::partition_id(partition_id),
                &mut [message("round-robin")],
            )
            .await
            .expect("round-robin send");
        sends.push((partition_id, started.elapsed()));
    }

    let current = producer.session_identity().await.unwrap();
    assert_eq!(
        (current.client_id, current.session),
        (identity.client_id, identity.session),
        "the producer must keep its session across sends to different primaries"
    );
    let reconnects: Vec<_> = std::iter::from_fn(|| events.try_recv().ok()).collect();
    assert!(
        reconnects.is_empty(),
        "sends to different primaries must not reconnect or sign in again: {reconnects:?}"
    );
    assert!(
        sends.iter().all(|(_, elapsed)| *elapsed < REFUSAL_WINDOW),
        "no send may wait out a refusal window (partition, send time): {sends:?}"
    );
}

#[iggy_harness(cluster_nodes = 5, server(sharding.cpu_allocation = "2"))]
#[ignore = "slow: about two minutes against a five-node cluster, run with --run-ignored only"]
async fn given_balanced_primaries_when_a_replica_fails_and_returns_should_rebalance_without_data_loss(
    harness: &mut TestHarness,
) {
    const TOPIC_COUNT: usize = 100;
    const PHASES: [&str; 3] = ["before-failure", "while-absent", "after-return"];

    let client = connect_without_login(harness.node(1).tcp_addr().unwrap()).await;
    client
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    let identity = client.session_identity().await.unwrap();
    client
        .create_stream(STREAM_NAME, &StreamCreateOptions::default())
        .await
        .unwrap();
    let stream = Identifier::named(STREAM_NAME).unwrap();
    // Every node stores every partition, so any node can take a primary.
    let options = TopicCreateOptions {
        partitions_count: Some(1),
        durability: Durability::Persisted,
        replication_factor: Some(5),
        message_expiry: Some(IggyExpiry::NeverExpire),
        ..TopicCreateOptions::default()
    };
    let mut topics = Vec::with_capacity(TOPIC_COUNT);
    for index in 0..TOPIC_COUNT {
        let name = format!("rebalance-{index}");
        client.create_topic(&stream, &name, &options).await.unwrap();
        topics.push(Identifier::named(&name).unwrap());
    }
    let mut request = RequestHeader {
        client: identity.client_id,
        session: identity.session,
        request: RAW_REQUEST_START,
        ..Default::default()
    };
    let initial =
        wait_for_balanced_routes(harness, &client, &stream, &topics, &[20; 5], &mut request).await;
    append_and_assert_partition_sentinels(&client, &stream, &topics, &PHASES[..1]).await;

    harness.kill_node(0).unwrap();
    let surviving = wait_for_balanced_routes(
        harness,
        &client,
        &stream,
        &topics,
        &[0, 25, 25, 25, 25],
        &mut request,
    )
    .await;
    append_and_assert_partition_sentinels(&client, &stream, &topics, &PHASES[..2]).await;

    harness.restart_node(0).unwrap();
    let returned =
        wait_for_balanced_routes(harness, &client, &stream, &topics, &[20; 5], &mut request).await;
    for (index, original) in initial.iter().enumerate() {
        assert_ne!(original.incarnation, 0);
        for current in [&surviving[index], &returned[index]] {
            assert_eq!(
                current.incarnation, original.incarnation,
                "{}",
                topics[index]
            );
            assert_eq!(current.partitions_count, 1, "{}", topics[index]);
            assert!(current.view >= original.view, "{}", topics[index]);
        }
        assert!(
            returned[index].view >= surviving[index].view,
            "{}",
            topics[index]
        );
    }
    append_and_assert_partition_sentinels(&client, &stream, &topics, &PHASES).await;
    let current_identity = client.session_identity().await.unwrap();
    assert_eq!(current_identity.client_id, identity.client_id);
    assert_eq!(current_identity.session, identity.session);
}

async fn wait_for_balanced_routes(
    harness: &TestHarness,
    client: &TcpClient,
    stream: &Identifier,
    topics: &[Identifier],
    expected_counts: &[usize],
    request: &mut RequestHeader,
) -> Vec<PartitionRouteResponse> {
    let mut last_counts = vec![vec![0; expected_counts.len()]; expected_counts.len()];
    timeout(REBALANCE_BUDGET, async {
        let binding = BindSessionRequest {
            version_info: ClientVersionInfo {
                protocol_version: IGGY_PROTOCOL_VERSION,
                sdk_name: WireName::new("routing-test").unwrap(),
                sdk_version: WireName::new("1.0.0").unwrap(),
            },
            identity: client.session_identity().await.unwrap(),
            bind_secret: client.session_bind_secret().await.unwrap(),
        }
        .to_bytes();
        let route_requests: Vec<_> = topics
            .iter()
            .map(|topic| {
                GetPartitionRouteRequest {
                    stream_id: identifier_to_wire(stream).unwrap(),
                    topic_id: identifier_to_wire(topic).unwrap(),
                    partition_id: PARTITION_ID,
                }
                .to_bytes()
            })
            .collect();
        let mut observers = Vec::with_capacity(expected_counts.len());
        for (node, count) in expected_counts.iter().enumerate() {
            if *count == 0 {
                continue;
            }
            let address = harness.node(node).tcp_addr().unwrap();
            let mut socket = raw_tcp::connect_to(address).await;
            loop {
                match data_request(&mut socket, request, BIND_SESSION_CODE, &binding, None).await {
                    Ok(_) => break,
                    Err(IggyError::TransientNotAccepted) => sleep(PRECONDITION_POLL).await,
                    Err(error) => panic!("node {node} refused the existing session: {error:?}"),
                }
            }
            assert_eq!(socket.peer_addr().unwrap(), address);
            observers.push((node, socket));
        }
        loop {
            let mut snapshots = Vec::with_capacity(observers.len());
            for (node, socket) in &mut observers {
                let mut routes = Vec::with_capacity(topics.len());
                for body in &route_requests {
                    match data_request(socket, request, GET_PARTITION_ROUTE_CODE, body, None).await {
                        Ok(body) => routes.push(PartitionRouteResponse::decode_from(&body).unwrap()),
                        Err(IggyError::TransientNotAccepted) => break,
                        Err(error) => panic!("node {node} refused a partition route: {error:?}"),
                    }
                }
                if routes.len() != topics.len() {
                    break;
                }
                let mut counts = vec![0; expected_counts.len()];
                for route in &routes {
                    counts[usize::from(route.primary_replica)] += 1;
                }
                last_counts[*node].clone_from(&counts);
                if counts != expected_counts {
                    break;
                }
                snapshots.push(routes);
            }
            if snapshots.len() == observers.len()
                && snapshots.windows(2).all(|pair| {
                    pair[0].iter().zip(&pair[1]).all(|(left, right)| {
                        (left.incarnation, left.partitions_count, left.view, left.primary_replica)
                            == (right.incarnation, right.partitions_count, right.view, right.primary_replica)
                    })
                })
            {
                return snapshots.remove(0);
            }
            sleep(PRECONDITION_POLL).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "partition primaries did not converge to {expected_counts:?} within {REBALANCE_BUDGET:?}; \
             physical-node observations: {last_counts:?}"
        )
    })
}

/// Producers write every partition back to back while the rebalancer moves
/// primaries to a returning replica. Every acknowledged send stays readable in
/// send order. A send that ends uncertain is never sent again, so no message
/// may appear twice. Each send ends acknowledged, uncertain or with the refusal
/// the SDK retries, and none waits longer than a move can fence its partition.
#[iggy_harness(cluster_nodes = 3, server(sharding.cpu_allocation = "2"))]
async fn given_producers_on_every_partition_when_primaries_move_should_keep_acknowledged_order_without_stalls(
    harness: &mut TestHarness,
) {
    const TOPIC_COUNT: usize = 12;
    const RETURNING_MOVES: usize = 4;

    let client = connect_without_login(harness.node(1).tcp_addr().unwrap()).await;
    client
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    let identity = client.session_identity().await.unwrap();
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
        let name = format!("moving-{index}");
        client.create_topic(&stream, &name, &options).await.unwrap();
        topics.push(Identifier::named(&name).unwrap());
    }
    let mut request = RequestHeader {
        client: identity.client_id,
        session: identity.session,
        request: RAW_REQUEST_START,
        ..Default::default()
    };
    wait_for_balanced_routes(harness, &client, &stream, &topics, &[4; 3], &mut request).await;
    harness.kill_node(0).unwrap();
    wait_for_balanced_routes(harness, &client, &stream, &topics, &[0, 6, 6], &mut request).await;

    let producing = Arc::new(AtomicUsize::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    let producers = spawn_producers(
        harness.node(1).tcp_addr().unwrap(),
        topics.clone(),
        Arc::clone(&producing),
        Arc::clone(&stop),
    );
    timeout(PRECONDITION_BUDGET, async {
        while producing.load(Ordering::Acquire) < topics.len() {
            sleep(PRECONDITION_POLL).await;
        }
    })
    .await
    .expect("every producer must acknowledge a send before the replica returns");
    let transfers_before = transfers_started(harness);
    harness.restart_node(0).unwrap();
    wait_for_balanced_routes(harness, &client, &stream, &topics, &[4; 3], &mut request).await;
    let transfers = transfers_started(harness) - transfers_before;
    stop.store(true, Ordering::Release);
    let logs = producers.join().expect("producer thread");

    let mut latencies: Vec<Duration> = logs
        .iter()
        .flat_map(|log| log.latencies.iter().copied())
        .collect();
    latencies.sort_unstable();
    println!(
        "{} sends across {transfers} primary moves: {} acknowledged, {} uncertain, {} refused, \
         {} unexpected; latency p50 {:?}, p99 {:?}, max {:?}",
        latencies.len(),
        logs.iter().map(|log| log.acknowledged.len()).sum::<usize>(),
        logs.iter().map(|log| log.uncertain.len()).sum::<usize>(),
        logs.iter().map(|log| log.refused.len()).sum::<usize>(),
        logs.iter().map(|log| log.unexpected.len()).sum::<usize>(),
        latencies[latencies.len() / 2],
        latencies[latencies.len() * 99 / 100],
        latencies[latencies.len() - 1],
    );
    assert!(
        transfers >= RETURNING_MOVES,
        "the producers ran across {transfers} moves, expected at least {RETURNING_MOVES}"
    );
    for (topic, log) in topics.iter().zip(&logs) {
        let sequences = read_sequences(&client, &stream, topic).await;
        assert_produced_history(topic, log, &sequences);
    }
}

/// What one producer saw of its sends. Sequence `n` is the `n`th send.
#[derive(Default)]
struct ProducerLog {
    acknowledged: Vec<u64>,
    uncertain: Vec<u64>,
    refused: Vec<u64>,
    unexpected: Vec<(u64, IggyError)>,
    latencies: Vec<Duration>,
}

/// The producers run on a thread of their own, so a blocking harness call on
/// the test thread does not stretch their latencies.
fn spawn_producers(
    address: SocketAddr,
    topics: Vec<Identifier>,
    producing: Arc<AtomicUsize>,
    stop: Arc<AtomicBool>,
) -> JoinHandle<Vec<ProducerLog>> {
    thread::spawn(move || {
        runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("producer runtime")
            .block_on(join_all(topics.iter().map(|topic| {
                produce_until_stopped(address, topic, &producing, &stop)
            })))
    })
}

async fn produce_until_stopped(
    address: SocketAddr,
    topic: &Identifier,
    producing: &AtomicUsize,
    stop: &AtomicBool,
) -> ProducerLog {
    let client = connect_without_login(address).await;
    client
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    let stream = Identifier::named(STREAM_NAME).unwrap();
    let partitioning = Partitioning::partition_id(PARTITION_ID);
    let mut log = ProducerLog::default();
    let mut sequence = 0;
    while !stop.load(Ordering::Acquire) {
        let payload = format!("{topic}:{sequence}");
        let started = Instant::now();
        let outcome = client
            .send_messages(&stream, topic, &partitioning, &mut [message(&payload)])
            .await;
        log.latencies.push(started.elapsed());
        match outcome {
            Ok(_) => {
                if log.acknowledged.is_empty() {
                    producing.fetch_add(1, Ordering::Release);
                }
                log.acknowledged.push(sequence);
            }
            Err(IggyError::OperationUncertain(operation)) => {
                client
                    .abandon_operation(operation)
                    .await
                    .expect("free the lane of an uncertain send");
                log.uncertain.push(sequence);
            }
            Err(IggyError::TransientNotAccepted) => log.refused.push(sequence),
            Err(error) => log.unexpected.push((sequence, error)),
        }
        sequence += 1;
    }
    log
}

fn transfers_started(harness: &TestHarness) -> usize {
    // Node 0 restarts, which truncates its log, and it never moves a primary away.
    (1..harness.cluster_size())
        .map(|node| harness.node(node).stdout_occurrences(TRANSFER_MARKER))
        .sum()
}

async fn read_sequences(client: &TcpClient, stream: &Identifier, topic: &Identifier) -> Vec<u64> {
    let mut sequences = Vec::new();
    let mut offset = 0;
    loop {
        let polled = client
            .poll_messages(
                stream,
                topic,
                PARTITION_ID,
                &Consumer::default(),
                &PollingStrategy::offset(offset),
                PollOptions {
                    count: READBACK_BATCH,
                    ..PollOptions::default()
                },
            )
            .await
            .unwrap();
        let Some(last) = polled.messages.last() else {
            return sequences;
        };
        offset = last.header.offset + 1;
        for message in &polled.messages {
            let payload = std::str::from_utf8(&message.payload).expect("a produced payload");
            let (name, sequence) = payload.rsplit_once(':').expect("a produced payload");
            assert_eq!(name, topic.to_string());
            sequences.push(sequence.parse().expect("a produced sequence"));
        }
    }
}

fn assert_produced_history(topic: &Identifier, log: &ProducerLog, sequences: &[u64]) {
    assert!(
        log.unexpected.is_empty(),
        "{topic}: sends ended with errors the SDK does not retry: {:?}",
        log.unexpected
    );
    let stalled: Vec<_> = log
        .latencies
        .iter()
        .enumerate()
        .filter(|(_, latency)| **latency > MOVE_STALL_BOUND)
        .collect();
    assert!(
        stalled.is_empty(),
        "{topic}: sends stalled past {MOVE_STALL_BOUND:?}: {stalled:?}"
    );
    if let Some(pair) = sequences.windows(2).find(|pair| pair[0] >= pair[1]) {
        panic!(
            "{topic}: sequence {} follows {} in the log",
            pair[1], pair[0]
        );
    }
    let read: HashSet<u64> = sequences.iter().copied().collect();
    let lost: Vec<_> = log
        .acknowledged
        .iter()
        .filter(|sequence| !read.contains(sequence))
        .collect();
    assert!(
        lost.is_empty(),
        "{topic}: acknowledged sends lost: {lost:?}"
    );
    let sent: HashSet<u64> = log
        .acknowledged
        .iter()
        .chain(&log.uncertain)
        .copied()
        .collect();
    let refused: Vec<_> = sequences
        .iter()
        .filter(|sequence| !sent.contains(sequence))
        .collect();
    assert!(
        refused.is_empty(),
        "{topic}: refused sends reached the log: {refused:?}"
    );
}
