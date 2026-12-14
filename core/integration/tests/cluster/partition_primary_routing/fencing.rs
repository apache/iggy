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

/// How long quorum evidence keeps partition admission open past
/// `HEARTBEAT_TIMEOUT`, as the server sets it.
const FRESHNESS_MARGIN: Duration = Duration::from_secs(3);

/// How late an isolated primary may close admission on a loaded machine.
const FENCE_SLACK: Duration = Duration::from_secs(2);

const FENCE_BOUND: Duration = HEARTBEAT_TIMEOUT
    .saturating_add(FRESHNESS_MARGIN)
    .saturating_add(FENCE_SLACK);

#[iggy_harness(cluster_nodes = 3)]
async fn given_a_partition_primary_leading_metadata_when_its_quorum_freezes_should_refuse_writes_until_it_resumes(
    harness: &mut TestHarness,
) {
    assert_isolated_primary_fence(harness, true).await;
}

#[iggy_harness(cluster_nodes = 3)]
async fn given_a_partition_primary_backing_up_metadata_when_its_quorum_freezes_should_refuse_writes_until_it_resumes(
    harness: &mut TestHarness,
) {
    assert_isolated_primary_fence(harness, false).await;
}

/// A partition primary whose quorum peers are frozen gets no fresh metadata
/// quorum evidence, whether it credits answered probes as the metadata primary
/// or probes as a backup. It must refuse partition writes with 58 once that
/// evidence is `commit_busy_heartbeat_timeout + 3s` old, admit nothing it refused, and
/// serve the partition again after the peers resume.
async fn assert_isolated_primary_fence(harness: &TestHarness, leads_metadata: bool) {
    const ADMITTED: [&str; 2] = ["before-isolation", "after-resume"];
    const REFUSED: &str = "refused-while-isolated";

    let client = connect_without_login(harness.node(0).tcp_addr().unwrap()).await;
    client
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    let (stream, topic, partitions) = create_topic_per_node(harness, &client).await;
    let leader = leader_node_index_via(harness, 0).await;
    let (partition_id, route) = primary_partition(
        harness,
        &client,
        &stream,
        &topic,
        partitions,
        leader,
        leads_metadata,
    )
    .await;
    let primary = usize::from(route.primary_replica);
    let address = harness.node(primary).tcp_addr().unwrap();
    let partitioning = Partitioning::partition_id(partition_id);
    client
        .send_messages(&stream, &topic, &partitioning, &mut [message(ADMITTED[0])])
        .await
        .unwrap();

    let (_probe, mut socket, mut request) = bind_probe_session(address).await;
    let poll = first_offset_poll(&stream, &topic, partition_id);
    data_request(
        &mut socket,
        &mut request,
        POLL_MESSAGES_CODE,
        &poll,
        Some(route.context()),
    )
    .await
    .expect("a primary with its quorum must serve the partition");

    let peers: Vec<usize> = (0..harness.cluster_size())
        .filter(|node| *node != primary)
        .collect();
    let isolated_at = Instant::now();
    for &peer in &peers {
        pause_node(harness, peer, true);
    }
    let fenced = timeout(FENCE_BOUND, async {
        loop {
            match data_request(
                &mut socket,
                &mut request,
                POLL_MESSAGES_CODE,
                &poll,
                Some(route.context()),
            )
            .await
            {
                Ok(_) => sleep(FENCE_PROBE_INTERVAL).await,
                Err(error) => break error,
            }
        }
    })
    .await;
    let write = data_request(
        &mut socket,
        &mut request,
        SEND_MESSAGES_CODE,
        &raw_send_body(partition_id, REFUSED),
        Some(route.context()),
    )
    .await;
    let refused_after = isolated_at.elapsed();
    for &peer in &peers {
        pause_node(harness, peer, false);
    }
    println!(
        "node {primary}, metadata leader {leader}, refused a write to partition {partition_id} \
         {refused_after:?} after isolation"
    );
    assert_eq!(
        fenced,
        Ok(IggyError::TransientNotAccepted),
        "the isolated primary must close partition admission within {FENCE_BOUND:?}"
    );
    assert_eq!(
        write.err(),
        Some(IggyError::TransientNotAccepted),
        "the isolated primary must refuse a write with 58"
    );
    assert!(
        refused_after <= FENCE_BOUND,
        "the write was refused {refused_after:?} after isolation, past {FENCE_BOUND:?}"
    );

    assert_admitted_writes_logged(&client, &stream, &topic, partition_id, ADMITTED).await;
}

/// The encoded poll of offset 0 of the partition, without auto-commit.
fn first_offset_poll(stream: &Identifier, topic: &Identifier, partition_id: u32) -> Bytes {
    PollMessagesRequest {
        consumer: consumer_to_wire(&Consumer::default()).unwrap(),
        stream_id: identifier_to_wire(stream).unwrap(),
        topic_id: identifier_to_wire(topic).unwrap(),
        partition_id: Some(partition_id),
        strategy: polling_strategy_to_wire(&PollingStrategy::offset(0)),
        count: 1,
        auto_commit: false,
    }
    .to_bytes()
}

/// Creates the stream and a topic with one partition per node.
async fn create_topic_per_node(
    harness: &TestHarness,
    client: &TcpClient,
) -> (Identifier, Identifier, u32) {
    client
        .create_stream(STREAM_NAME, &StreamCreateOptions::default())
        .await
        .unwrap();
    let stream = Identifier::named(STREAM_NAME).unwrap();
    let topic = Identifier::named(TOPIC_NAME).unwrap();
    let partitions = u32::try_from(harness.cluster_size()).unwrap();
    let options = TopicCreateOptions {
        partitions_count: Some(partitions),
        ..TopicCreateOptions::default()
    };
    client
        .create_topic(&stream, TOPIC_NAME, &options)
        .await
        .unwrap();
    (stream, topic, partitions)
}

/// The partition whose primary is the metadata leader when `leads_metadata` holds, or one whose
/// primary is not.
async fn primary_partition(
    harness: &TestHarness,
    client: &TcpClient,
    stream: &Identifier,
    topic: &Identifier,
    partitions: u32,
    leader: usize,
    leads_metadata: bool,
) -> (u32, PartitionRouteResponse) {
    let mut routes = Vec::with_capacity(harness.cluster_size());
    for partition_id in 0..partitions {
        routes.push(partition_route(client, stream, topic, partition_id).await);
    }
    (0..partitions)
        .zip(routes)
        .find(|(_, route)| (usize::from(route.primary_replica) == leader) == leads_metadata)
        .expect("one partition primary on every node, the metadata primary among them")
}

/// After the peers resume, the partition takes the last admitted write and holds only the admitted
/// ones.
async fn assert_admitted_writes_logged(
    client: &TcpClient,
    stream: &Identifier,
    topic: &Identifier,
    partition_id: u32,
    admitted: [&str; 2],
) {
    timeout(
        DATA_FAILOVER_BUDGET,
        client.send_messages(
            stream,
            topic,
            &Partitioning::partition_id(partition_id),
            &mut [message(admitted[1])],
        ),
    )
    .await
    .expect("the cluster must answer a write after the peers resume")
    .expect("the cluster must accept a write after the peers resume");
    let polled = client
        .poll_messages(
            stream,
            topic,
            partition_id,
            &Consumer::default(),
            &PollingStrategy::offset(0),
            PollOptions {
                count: u32::try_from(admitted.len() + 1).unwrap(),
                ..PollOptions::default()
            },
        )
        .await
        .unwrap();
    let payloads: Vec<&[u8]> = polled
        .messages
        .iter()
        .map(|message| message.payload.as_ref())
        .collect();
    assert_eq!(
        payloads,
        admitted.map(str::as_bytes),
        "a write refused with 58 must not reach the log"
    );
}

/// Logs in a probe client and binds its session on a raw connection to `address`. The probe stays
/// connected while the caller uses the session.
async fn bind_probe_session(address: SocketAddr) -> (TcpClient, TcpStream, RequestHeader) {
    let probe = connect_without_login(address).await;
    probe
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    let identity = probe.session_identity().await.unwrap();
    let binding = BindSessionRequest {
        version_info: ClientVersionInfo {
            protocol_version: IGGY_PROTOCOL_VERSION,
            sdk_name: WireName::new("routing-test").unwrap(),
            sdk_version: WireName::new("1.0.0").unwrap(),
        },
        identity,
        bind_secret: probe.session_bind_secret().await.unwrap(),
    }
    .to_bytes();
    let mut request = RequestHeader {
        client: identity.client_id,
        session: identity.session,
        request: RAW_REQUEST_START,
        ..Default::default()
    };
    let mut socket = raw_tcp::connect_to(address).await;
    data_request(&mut socket, &mut request, BIND_SESSION_CODE, &binding, None)
        .await
        .expect("bind the probe session on the partition primary");
    (probe, socket, request)
}

fn raw_send_body(partition_id: u32, payload: &str) -> Bytes {
    let stream_id = WireIdentifier::named(STREAM_NAME).unwrap();
    let topic_id = WireIdentifier::named(TOPIC_NAME).unwrap();
    let partitioning = WirePartitioning::PartitionId(partition_id);
    let messages = [RawMessage {
        id: 0,
        origin_timestamp: 0,
        headers: None,
        payload: payload.as_bytes(),
    }];
    let mut body = BytesMut::with_capacity(SendMessagesEncoder::encoded_size(
        &stream_id,
        &topic_id,
        &partitioning,
        &messages,
    ));
    SendMessagesEncoder::encode(&mut body, &stream_id, &topic_id, &partitioning, &messages)
        .unwrap();
    body.freeze()
}
