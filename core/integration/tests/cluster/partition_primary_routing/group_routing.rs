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

const OFFSET_GROUP_NAME: &str = "offset-routing-group";

#[iggy_harness(cluster_nodes = 3, server(
    metadata.journal_slots = "256",
    consumer_group.rebalancing_timeout = "1s",
))]
async fn given_different_metadata_and_partition_primaries_when_group_auto_commits_should_return_messages(
    harness: &mut TestHarness,
) {
    assert_group_auto_commit_routing(harness, TransportProtocol::Tcp).await;
}

#[iggy_harness(cluster_nodes = 3, server(
    metadata.journal_slots = "256",
    consumer_group.rebalancing_timeout = "1s",
))]
async fn given_different_metadata_and_partition_primaries_when_quic_group_auto_commits_should_return_messages(
    harness: &mut TestHarness,
) {
    assert_group_auto_commit_routing(harness, TransportProtocol::Quic).await;
}

#[iggy_harness(cluster_nodes = 3, server(consumer_group.rebalancing_timeout = "1s"))]
async fn given_cached_quic_group_route_when_partition_primary_stops_should_resume_on_new_primary(
    harness: &mut TestHarness,
) {
    let primary = leader_node_index_via(harness, 0).await;
    let producer = harness.root_client_for_node(primary).await.unwrap();
    let stream = Identifier::named(STREAM_NAME).unwrap();
    let topic = Identifier::named(TOPIC_NAME).unwrap();
    producer
        .create_stream(STREAM_NAME, &StreamCreateOptions::default())
        .await
        .unwrap();
    producer
        .create_topic(
            &stream,
            TOPIC_NAME,
            &TopicCreateOptions {
                partitions_count: Some(1),
                message_expiry: Some(IggyExpiry::NeverExpire),
                messages_required_to_save: Some(1),
                durability: Durability::Persisted,
                consumer_offset_durability: Durability::Persisted,
                ..TopicCreateOptions::default()
            },
        )
        .await
        .unwrap();
    let mut messages: Vec<_> = GROUP_PAYLOADS.into_iter().map(message).collect();
    producer
        .send_messages(
            &stream,
            &topic,
            &Partitioning::partition_id(PARTITION_ID),
            &mut messages,
        )
        .await
        .unwrap();

    let coordinator = (primary + 1) % harness.cluster_size();
    let member = harness
        .node(coordinator)
        .quic_client()
        .unwrap()
        .with_reconnecting_root_login()
        .connect()
        .await
        .unwrap();
    member
        .create_consumer_group(&stream, &topic, GROUP_NAME)
        .await
        .unwrap();
    let group = Identifier::named(GROUP_NAME).unwrap();
    member
        .join_consumer_group(&stream, &topic, &group)
        .await
        .unwrap();
    integration::harness::wait_for_consumer_group_assignment(
        &member,
        &stream,
        &topic,
        &group,
        1,
        PRECONDITION_BUDGET,
    )
    .await;
    let consumer = Consumer::group(group);
    for expected in GROUP_PAYLOADS {
        let polled = member
            .poll_messages(
                &stream,
                &topic,
                PARTITION_ID,
                &consumer,
                &PollingStrategy::next(),
                PollOptions {
                    count: 1,
                    commit: CommitPolicy::OnRead,
                    ..PollOptions::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(polled.messages.len(), 1);
        assert_eq!(polled.messages[0].payload.as_ref(), expected.as_bytes());
    }

    assert_cached_route_after_primary_loss(harness, &member, primary, &stream, &topic, &consumer)
        .await;
}

#[iggy_harness(cluster_nodes = 3, server(
    metadata.journal_slots = "256",
    consumer_group.rebalancing_timeout = "1s",
))]
async fn given_different_metadata_and_partition_primaries_when_websocket_group_auto_commits_should_return_messages(
    harness: &mut TestHarness,
) {
    assert_group_auto_commit_routing(harness, TransportProtocol::WebSocket).await;
}

#[iggy_harness(cluster_nodes = 3, server(
    metadata.journal_slots = "256",
    http.jwt.encoding_secret = "0123456789abcdef0123456789abcdef",
    http.jwt.decoding_secret = "0123456789abcdef0123456789abcdef"
))]
async fn given_split_primaries_when_http_auto_commits_on_a_backup_should_replicate_offsets(
    harness: &mut TestHarness,
) {
    let (partition_primary, metadata_primary, _) = seed_split_primaries(harness).await;
    assert_ne!(partition_primary, metadata_primary);
    let client = harness
        .node(metadata_primary)
        .http_client()
        .unwrap()
        .with_root_login()
        .connect()
        .await
        .unwrap();
    let stream = Identifier::named(STREAM_NAME).unwrap();
    let topic = Identifier::named(TOPIC_NAME).unwrap();
    let consumer = Consumer::default();
    let response = timeout(
        GROUP_POLL_BUDGET,
        client.poll_messages(
            &stream,
            &topic,
            PARTITION_ID,
            &consumer,
            &PollingStrategy::first(),
            PollOptions {
                count: u32::try_from(GROUP_PAYLOADS.len()).unwrap(),
                commit: CommitPolicy::OnRead,
                ..PollOptions::default()
            },
        ),
    )
    .await
    .expect("HTTP auto-commit must forward to the partition primary")
    .unwrap();
    assert_eq!(response.messages.len(), GROUP_PAYLOADS.len());
    for (message, expected) in response.messages.iter().zip(GROUP_PAYLOADS) {
        assert_eq!(message.payload.as_ref(), expected.as_bytes());
    }
    assert_routed_offset_from_each_node(
        harness,
        &consumer,
        Some((GROUP_PAYLOADS.len() - 1) as u64),
    )
    .await;
}

#[iggy_harness(cluster_nodes = 3, server(metadata.journal_slots = "256"))]
#[ignore = "requires Go; run this test explicitly with --ignored"]
async fn given_split_primaries_when_go_group_auto_commits_should_preserve_membership(
    harness: &mut TestHarness,
) {
    run_go_split_primary_test(
        harness,
        "TestE2E_SplitPrimaryPollsPreserveCoordinatorMembership",
    )
    .await;
}

#[iggy_harness(cluster_nodes = 3, server(metadata.journal_slots = "256"))]
#[ignore = "requires Go; run this test explicitly with --ignored"]
async fn given_split_primaries_when_go_group_commits_manually_should_preserve_membership(
    harness: &mut TestHarness,
) {
    run_go_split_primary_test(
        harness,
        "TestE2E_SplitPrimaryManualCommitPreservesMembership",
    )
    .await;
}

async fn run_go_split_primary_test(harness: &mut TestHarness, test: &str) {
    let (_, metadata_primary, _) = seed_split_primaries(harness).await;
    let output = tokio::process::Command::new("go")
        .args([
            "test",
            "./tests",
            "-run",
            &format!("^{test}$"),
            "-count=1",
            "-v",
        ])
        .current_dir(std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../foreign/go"))
        .env(
            "IGGY_TCP_ADDRESS",
            harness
                .node(metadata_primary)
                .tcp_addr()
                .unwrap()
                .to_string(),
        )
        .env("IGGY_POLL_ROUTING_STREAM", STREAM_NAME)
        .env("IGGY_POLL_ROUTING_TOPIC", TOPIC_NAME)
        .env(
            "IGGY_POLL_ROUTING_MESSAGES_PER_PARTITION",
            GROUP_PAYLOADS.len().to_string(),
        )
        .kill_on_drop(true)
        .output()
        .await
        .expect("run Go SDK test with the seeded cluster");
    // `go test` also succeeds when the test skips or no test matches.
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains(&format!("--- PASS: {test} (")),
        "Go SDK routing regression {test} failed or did not run:\n{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

async fn assert_group_offset_routing(
    harness: &TestHarness,
    member: &IggyClient,
    metadata_address: &str,
) {
    let stream = Identifier::named(STREAM_NAME).unwrap();
    let topic = Identifier::named(TOPIC_NAME).unwrap();
    let group = Identifier::named(OFFSET_GROUP_NAME).unwrap();
    let consumer = Consumer::group(group.clone());
    member
        .create_consumer_group(&stream, &topic, OFFSET_GROUP_NAME)
        .await
        .unwrap();
    member
        .join_consumer_group(&stream, &topic, &group)
        .await
        .unwrap();
    integration::harness::wait_for_consumer_group_assignment(
        member,
        &stream,
        &topic,
        &group,
        1,
        PRECONDITION_BUDGET,
    )
    .await;
    let before = member.get_me().await.unwrap();
    for offset in 0..GROUP_PAYLOADS.len() as u64 {
        timeout(
            GROUP_POLL_BUDGET,
            member.store_consumer_offset(&consumer, &stream, &topic, Some(PARTITION_ID), offset),
        )
        .await
        .expect("manual group commit must reach the partition primary")
        .expect("manual group commit must preserve its coordinator membership");
        assert_eq!(
            member.get_connection_info().await.server_address,
            metadata_address
        );
        assert_eq!(member.get_me().await.unwrap().client_id, before.client_id);
    }
    let expected_offset = (GROUP_PAYLOADS.len() - 1) as u64;
    assert_routed_offset_from_each_node(harness, &consumer, Some(expected_offset)).await;
    member
        .delete_consumer_offset(&consumer, &stream, &topic, Some(PARTITION_ID))
        .await
        .unwrap();
    assert_eq!(
        member.get_connection_info().await.server_address,
        metadata_address
    );
    let membership = member
        .get_consumer_group(&stream, &topic, &group)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(membership.members_count, 1);
    assert_eq!(membership.members[0].partitions, [PARTITION_ID]);
    member
        .leave_consumer_group(&stream, &topic, &group)
        .await
        .unwrap();
    assert_routed_offset_from_each_node(harness, &consumer, None).await;
    for (group_name, commit) in [
        (
            "interval-offset-group",
            CommitPolicy::Auto(AutoCommit {
                interval: Some(NonZeroIggyDuration::ONE_SECOND),
                every: None,
                after: CommitAfter::Delivery,
            }),
        ),
        ("default-offset-group", CommitPolicy::OnRead),
    ] {
        let mut interval_consumer = member
            .consumer_group(group_name, STREAM_NAME, TOPIC_NAME)
            .unwrap()
            .poll_options(PollOptions {
                count: u32::try_from(GROUP_PAYLOADS.len()).unwrap(),
                commit,
                ..PollOptions::wait(IggyDuration::ONE_SECOND)
            })
            .build();
        interval_consumer.init().await.unwrap();
        for _ in GROUP_PAYLOADS {
            timeout(GROUP_POLL_BUDGET, interval_consumer.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
        }
        let consumer = Consumer::group(Identifier::named(group_name).unwrap());
        assert_routed_offset_from_each_node(harness, &consumer, Some(expected_offset)).await;
        assert_eq!(
            member.get_connection_info().await.server_address,
            metadata_address
        );
        assert_eq!(member.get_me().await.unwrap().client_id, before.client_id);
        interval_consumer.shutdown().await.unwrap();
    }
}

async fn assert_routed_offset_from_each_node(
    harness: &TestHarness,
    consumer: &Consumer,
    expected: Option<u64>,
) {
    let stream = Identifier::named(STREAM_NAME).unwrap();
    let topic = Identifier::named(TOPIC_NAME).unwrap();
    for node in 0..harness.cluster_size() {
        let address = harness.node(node).tcp_addr().unwrap();
        let replica = connect_without_login(address).await;
        replica
            .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
            .await
            .unwrap();
        timeout(PRECONDITION_BUDGET, async {
            loop {
                let offset = replica
                    .get_consumer_offset(consumer, &stream, &topic, Some(PARTITION_ID))
                    .await
                    .unwrap();
                if offset.map(|offset| offset.stored_offset) == expected {
                    break;
                }
                sleep(PRECONDITION_POLL).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "a client starting on node {node} must read offset {expected:?} from the primary"
            )
        });
    }
}

async fn assert_group_auto_commit_routing(harness: &mut TestHarness, transport: TransportProtocol) {
    let (partition_primary, metadata_primary, partition_view) = seed_split_primaries(harness).await;
    let stream = Identifier::named(STREAM_NAME).unwrap();
    let topic = Identifier::named(TOPIC_NAME).unwrap();
    let metadata_node = harness.node(metadata_primary);
    let (builder, address) = match transport {
        TransportProtocol::Tcp => (metadata_node.tcp_client(), metadata_node.tcp_addr()),
        TransportProtocol::Quic => (metadata_node.quic_client(), metadata_node.quic_addr()),
        TransportProtocol::WebSocket => (
            metadata_node.websocket_client(),
            metadata_node.websocket_addr(),
        ),
        TransportProtocol::Http => panic!("this test requires a binary transport"),
    };
    let member = builder
        .unwrap()
        .with_reconnecting_root_login()
        .connect()
        .await
        .unwrap();
    let metadata_address = address.unwrap().to_string();
    await_backup_seeded(&member, &stream, &topic).await;
    assert_group_offset_routing(harness, &member, &metadata_address).await;
    let (group, membership) = join_single_member_group(&member, &stream, &topic).await;
    assert_eq!(
        member.get_connection_info().await.server_address,
        metadata_address
    );
    let backup_view = read_partition_superblock_state(&harness.node(metadata_primary).data_path())
        .map_or(INITIAL_VIEW, |state| state.view);
    assert_eq!(
        backup_view, partition_view,
        "the partition view must not follow the metadata-only election"
    );

    let consumer = Consumer::group(group);
    for expected in GROUP_PAYLOADS {
        let result = timeout(
            GROUP_POLL_BUDGET,
            member.poll_messages(
                &stream,
                &topic,
                PARTITION_ID,
                &consumer,
                &PollingStrategy::next(),
                PollOptions {
                    count: 1,
                    commit: CommitPolicy::OnRead,
                    ..PollOptions::default()
                },
            ),
        )
        .await
        .expect("an auto-commit group poll must complete within its routing budget");
        let endpoint = member.get_connection_info().await.server_address;
        let polled = result.unwrap_or_else(|error| {
            panic!(
                "a joined group must poll across different primaries: {error:?}; \
                 metadata primary={metadata_primary}, partition primary={partition_primary}, \
                 connection before={metadata_address}, connection after={endpoint}"
            )
        });
        assert_eq!(
            polled.messages.len(),
            1,
            "the assigned partition has unread messages"
        );
        assert_eq!(polled.messages[0].payload.as_ref(), expected.as_bytes());
        assert_eq!(
            endpoint, metadata_address,
            "a data poll must retain the metadata connection"
        );
        let current_membership = member
            .get_consumer_group(&stream, &topic, &consumer.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(current_membership.members_count, 1);
        assert_eq!(current_membership.members[0].id, membership.members[0].id);
    }

    let expected_offset = u64::try_from(GROUP_PAYLOADS.len() - 1).unwrap();
    assert_routed_offset_from_each_node(harness, &consumer, Some(expected_offset)).await;
    assert_data_session_fences(
        harness,
        &member,
        partition_primary,
        &stream,
        &topic,
        &consumer,
    )
    .await;
}

/// Waits until the backup that `member` reads holds every seeded message.
async fn await_backup_seeded(member: &IggyClient, stream: &Identifier, topic: &Identifier) {
    timeout(PRECONDITION_BUDGET, async {
        loop {
            let polled = member
                .poll_messages(
                    stream,
                    topic,
                    PARTITION_ID,
                    &Consumer::default(),
                    &PollingStrategy::first(),
                    PollOptions {
                        count: u32::try_from(GROUP_PAYLOADS.len()).unwrap(),
                        ..PollOptions::default()
                    },
                )
                .await
                .expect("the metadata leader can read the backup without committing offsets");
            if polled.messages.len() == GROUP_PAYLOADS.len() {
                break;
            }
            sleep(PRECONDITION_POLL).await;
        }
    })
    .await
    .expect("the metadata leader's backup must hold both seeded messages");
}

/// Creates the group and joins it with `member`, which gets the one partition.
async fn join_single_member_group(
    member: &IggyClient,
    stream: &Identifier,
    topic: &Identifier,
) -> (Identifier, ConsumerGroupDetails) {
    member
        .create_consumer_group(stream, topic, GROUP_NAME)
        .await
        .unwrap();
    let group = Identifier::named(GROUP_NAME).unwrap();
    member
        .join_consumer_group(stream, topic, &group)
        .await
        .unwrap();
    integration::harness::wait_for_consumer_group_assignment(
        member,
        stream,
        topic,
        &group,
        1,
        PRECONDITION_BUDGET,
    )
    .await;
    let membership = member
        .get_consumer_group(stream, topic, &group)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(membership.members_count, 1);
    assert_eq!(membership.members[0].partitions, [PARTITION_ID]);
    (group, membership)
}

async fn assert_cached_route_after_primary_loss(
    harness: &mut TestHarness,
    member: &IggyClient,
    previous_primary: usize,
    stream: &Identifier,
    topic: &Identifier,
    consumer: &Consumer,
) -> usize {
    const PAYLOAD: &str = "message-after-partition-failover";
    let mut receiver = member
        .consumer_group(GROUP_NAME, STREAM_NAME, TOPIC_NAME)
        .unwrap()
        .poll_options(PollOptions {
            count: 1,
            commit: CommitPolicy::OnRead,
            ..PollOptions::wait(IggyDuration::ONE_SECOND)
        })
        .build();
    receiver.init().await.unwrap();
    assert_eq!(
        member
            .poll_messages(
                stream,
                topic,
                PARTITION_ID,
                consumer,
                &PollingStrategy::next(),
                PollOptions {
                    count: 1,
                    commit: CommitPolicy::OnRead,
                    ..PollOptions::default()
                },
            )
            .await
            .unwrap()
            .messages,
        [] as [IggyMessage; 0]
    );
    let membership = member
        .get_consumer_group(stream, topic, &consumer.id)
        .await
        .unwrap()
        .unwrap();
    harness.stop_node(previous_primary).unwrap();
    let primary = await_new_primary(harness, member, previous_primary, stream, topic).await;
    let producer = connect_without_login(harness.node(primary).tcp_addr().unwrap()).await;
    producer
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    producer
        .send_messages(
            stream,
            topic,
            &Partitioning::partition_id(PARTITION_ID),
            &mut [message(PAYLOAD)],
        )
        .await
        .unwrap();
    let delivered = timeout(DATA_FAILOVER_BUDGET, async {
        loop {
            match receiver.next().await.expect("the consumer must stay open") {
                Ok(message) => break message,
                // A refused read stored no offset.
                Err(ReadError {
                    error: IggyError::TransientNotAccepted | IggyError::TransientNotCommitted,
                    ..
                }) => {}
                // The old owner stopped before this message was sent, so a lost reply cannot hide it.
                Err(ReadError {
                    error: IggyError::FetchProgressUncertain(operation),
                    ..
                }) => {
                    assert!(
                        matches!(
                            receiver.seek(PARTITION_ID, PollingStrategy::next()).await,
                            Err(IggyError::PartitionLaneBlocked(partition, blocking))
                                if partition == PARTITION_ID && blocking == operation
                        ),
                        "an uncertain read must block its partition until it is abandoned"
                    );
                    member.abandon_operation(operation).await.unwrap();
                    receiver
                        .seek(PARTITION_ID, PollingStrategy::next())
                        .await
                        .unwrap();
                }
                Err(error) => panic!("poll could not recover its cached data route: {error:?}"),
            }
        }
    })
    .await
    .expect("IggyConsumer must resume after the data primary stops");
    assert_eq!(delivered.message.payload.as_ref(), PAYLOAD.as_bytes());
    let current = member
        .get_consumer_group(stream, topic, &consumer.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(current.members_count, 1);
    assert_eq!(current.members[0].id, membership.members[0].id);
    primary
}

/// The node that the metadata coordinator names as the new primary of the partition.
async fn await_new_primary(
    harness: &TestHarness,
    member: &IggyClient,
    previous_primary: usize,
    stream: &Identifier,
    topic: &Identifier,
) -> usize {
    let route_request = GetPartitionRouteRequest {
        stream_id: identifier_to_wire(stream).unwrap(),
        topic_id: identifier_to_wire(topic).unwrap(),
        partition_id: PARTITION_ID,
    }
    .to_bytes();
    timeout(PRECONDITION_BUDGET, async {
        loop {
            match member
                .send_binary_request(GET_PARTITION_ROUTE_CODE, route_request.clone())
                .await
            {
                Ok(response) => {
                    let route = PartitionRouteResponse::decode_from(&response).unwrap();
                    let node = usize::from(route.primary_replica);
                    assert!(node < harness.cluster_size());
                    if node != previous_primary {
                        break node;
                    }
                }
                Err(IggyError::TransientNotAccepted) => {}
                Err(error) => panic!("route discovery failed during partition election: {error:?}"),
            }
            sleep(PRECONDITION_POLL).await;
        }
    })
    .await
    .expect("the live metadata coordinator must discover the new partition primary")
}

async fn assert_data_session_fences(
    harness: &TestHarness,
    member: &IggyClient,
    partition_primary: usize,
    stream: &Identifier,
    topic: &Identifier,
    consumer: &Consumer,
) {
    let strategy = PollingStrategy::next();
    let poll = auto_commit_poll(consumer, stream, topic, &strategy);
    let route = member_route(member, stream, topic).await;
    let address = harness.node(partition_primary).tcp_addr().unwrap();
    let mut data = raw_tcp::connect_to(address).await;
    let mut binding = bind_request_for(member).await;
    let mut request = RequestHeader {
        client: binding.identity.client_id,
        session: binding.identity.session,
        request: RAW_REQUEST_START,
        ..Default::default()
    };
    let (_observer, _other, _anonymous) =
        assert_foreign_binds_refused(harness, member, partition_primary, address, &binding).await;
    attach_with_exact_epoch(&mut data, &mut request, &binding).await;
    let (context, unbound) =
        first_poll_contexts(&mut data, &mut request, &poll, &strategy, route.context()).await;

    member
        .leave_consumer_group(stream, topic, &consumer.id)
        .await
        .unwrap();
    await_member_left(&mut data, &mut request, stream, topic, &consumer.id).await;
    assert_polls_need_resync(&mut data, &mut request, &poll, &strategy, context, unbound).await;
    assert_departed_commit_refused(&mut data, &mut request, consumer, stream, topic, context).await;

    let context = rejoin_with_newer_owner(member, stream, topic, consumer, context).await;
    binding.identity.metadata_watermark =
        binding.identity.metadata_watermark.max(context.metadata_op);
    data_request(
        &mut data,
        &mut request,
        BIND_SESSION_CODE,
        &binding.to_bytes(),
        None,
    )
    .await
    .unwrap();
    member.logout_user().await.unwrap();
    await_logout_fenced(&mut data, &mut request, &poll, context).await;
    assert_eq!(data.peer_addr().unwrap(), address);
}

/// The bind request for the session of `member`, which must use a binary transport.
async fn bind_request_for(member: &IggyClient) -> BindSessionRequest {
    let client = member.client();
    let client = client.read().await;
    let (identity, bind_secret) = match &*client {
        ClientWrapper::Tcp(client) => (
            client.session_identity().await.unwrap(),
            client.session_bind_secret().await,
        ),
        ClientWrapper::Quic(client) => (
            client.session_identity().await.unwrap(),
            client.session_bind_secret().await,
        ),
        ClientWrapper::WebSocket(client) => (
            client.session_identity().await.unwrap(),
            client.session_bind_secret().await,
        ),
        ClientWrapper::Http(_) | ClientWrapper::Iggy(_) => {
            panic!("fixture requires a binary transport");
        }
    };
    BindSessionRequest {
        version_info: ClientVersionInfo {
            protocol_version: IGGY_PROTOCOL_VERSION,
            sdk_name: WireName::new("routing-test").unwrap(),
            sdk_version: WireName::new("1.0.0").unwrap(),
        },
        identity,
        bind_secret: bind_secret.unwrap(),
    }
}

/// One message of the partition for `consumer`, with auto-commit.
fn auto_commit_poll(
    consumer: &Consumer,
    stream: &Identifier,
    topic: &Identifier,
    strategy: &PollingStrategy,
) -> Bytes {
    PollMessagesRequest {
        consumer: consumer_to_wire(consumer).unwrap(),
        stream_id: identifier_to_wire(stream).unwrap(),
        topic_id: identifier_to_wire(topic).unwrap(),
        partition_id: Some(PARTITION_ID),
        strategy: polling_strategy_to_wire(strategy),
        count: 1,
        auto_commit: true,
    }
    .to_bytes()
}

/// The route of the partition as `member` reads it.
async fn member_route(
    member: &IggyClient,
    stream: &Identifier,
    topic: &Identifier,
) -> PartitionRouteResponse {
    let route_request = GetPartitionRouteRequest {
        stream_id: identifier_to_wire(stream).unwrap(),
        topic_id: identifier_to_wire(topic).unwrap(),
        partition_id: PARTITION_ID,
    }
    .to_bytes();
    let response = member
        .send_binary_request(GET_PARTITION_ROUTE_CODE, route_request)
        .await
        .unwrap();
    PartitionRouteResponse::decode_from(&response).unwrap()
}

/// Another user and an anonymous client cannot bind the session. Returns the clients it opened,
/// which stay connected while the caller uses the session.
async fn assert_foreign_binds_refused(
    harness: &TestHarness,
    member: &IggyClient,
    partition_primary: usize,
    address: SocketAddr,
    binding: &BindSessionRequest,
) -> (IggyClient, TcpClient, TcpClient) {
    const WRONG_BIND_SECRET: [u8; 32] = [0; 32];
    const OTHER_USER: &str = "routing-other-user";
    const OTHER_PASSWORD: &str = "routing-other-password";

    member
        .create_user(
            OTHER_USER,
            OTHER_PASSWORD,
            UserStatus::Active,
            None,
            &UserCreateOptions::default(),
        )
        .await
        .unwrap();
    let other_user = Identifier::named(OTHER_USER).unwrap();
    let observer = harness
        .root_client_for_node(partition_primary)
        .await
        .unwrap();
    timeout(PRECONDITION_BUDGET, async {
        while observer.get_user(&other_user).await.unwrap().is_none() {
            sleep(PRECONDITION_POLL).await;
        }
    })
    .await
    .expect("the metadata observer must see the new user before login");
    let other = connect_without_login(address).await;
    other.login_user(OTHER_USER, OTHER_PASSWORD).await.unwrap();
    assert!(
        matches!(
            other
                .send_raw_with_response(BIND_SESSION_CODE, binding.to_bytes())
                .await,
            Err(IggyError::AlreadyAuthenticated)
        ),
        "authentication as another user must not authorize attachment"
    );
    let anonymous = connect_without_login(address).await;
    let mut wrong_secret = binding.clone();
    wrong_secret.bind_secret = BindSecret::new(Box::new(WRONG_BIND_SECRET));
    assert!(matches!(
        anonymous
            .send_raw_with_response(BIND_SESSION_CODE, wrong_secret.to_bytes())
            .await,
        Err(IggyError::Unauthenticated)
    ));
    (observer, other, anonymous)
}

/// Binding with a newer session epoch fails, and binding with the exact one attaches the
/// connection.
async fn attach_with_exact_epoch(
    data: &mut TcpStream,
    request: &mut RequestHeader,
    binding: &BindSessionRequest,
) {
    let mut wrong_epoch = binding.clone();
    wrong_epoch.identity.session += 1;
    assert!(
        matches!(
            data_request(
                data,
                request,
                BIND_SESSION_CODE,
                &wrong_epoch.to_bytes(),
                None
            )
            .await,
            Err(IggyError::InvalidSession(_))
        ),
        "attachment must require the exact parent epoch"
    );
    data_request(data, request, BIND_SESSION_CODE, &binding.to_bytes(), None)
        .await
        .unwrap();
}

/// Polls once through the attached session and checks that owner 0 binds to the owner the primary
/// installed. Returns the owner context and the same context with owner 0.
async fn first_poll_contexts(
    data: &mut TcpStream,
    request: &mut RequestHeader,
    poll: &[u8],
    strategy: &PollingStrategy,
    route_context: PartitionContext,
) -> (PartitionContext, PartitionContext) {
    let first_poll = data_request(data, request, POLL_MESSAGES_CODE, poll, Some(route_context))
        .await
        .unwrap();
    let context = PolledMessages::from_bytes(first_poll, strategy)
        .unwrap()
        .context();
    assert_ne!(context.owner_generation, 0);
    // A caller without the owner generation sends 0, and the primary binds it
    // to the owner it installed for this session.
    let mut unbound = context;
    unbound.owner_generation = 0;
    let response = data_request(data, request, POLL_MESSAGES_CODE, poll, Some(unbound))
        .await
        .expect("owner 0 must bind to the owner installed for this session");
    assert_eq!(
        PolledMessages::from_bytes(response, strategy)
            .unwrap()
            .partition_id,
        PARTITION_ID
    );
    (context, unbound)
}

/// Waits until the data node reports the group without members.
async fn await_member_left(
    data: &mut TcpStream,
    request: &mut RequestHeader,
    stream: &Identifier,
    topic: &Identifier,
    group_id: &Identifier,
) {
    let membership_query = GetConsumerGroupRequest {
        stream_id: identifier_to_wire(stream).unwrap(),
        topic_id: identifier_to_wire(topic).unwrap(),
        group_id: identifier_to_wire(group_id).unwrap(),
    }
    .to_bytes();
    timeout(PRECONDITION_BUDGET, async {
        loop {
            let response = data_request(
                data,
                request,
                GET_CONSUMER_GROUP_CODE,
                &membership_query,
                None,
            )
            .await
            .unwrap();
            let membership = ConsumerGroupDetailsResponse::decode_from(&response).unwrap();
            if membership.group.members_count == 0 {
                break;
            }
            sleep(PRECONDITION_POLL).await;
        }
    })
    .await
    .expect("the data node must observe the member leaving");
}

/// After the member left, a poll with its owner context or with owner 0 asks the caller to resync.
async fn assert_polls_need_resync(
    data: &mut TcpStream,
    request: &mut RequestHeader,
    poll: &[u8],
    strategy: &PollingStrategy,
    context: PartitionContext,
    unbound: PartitionContext,
) {
    let response = data_request(data, request, POLL_MESSAGES_CODE, poll, Some(context))
        .await
        .unwrap();
    let polled = PolledMessages::from_bytes(response, strategy).unwrap();
    assert_eq!(
        polled.partition_id, RESYNC_REQUIRED_PARTITION_SENTINEL,
        "the attached session must respect the member leaving"
    );
    assert_eq!(polled.messages, [] as [IggyMessage; 0]);
    let response = data_request(data, request, POLL_MESSAGES_CODE, poll, Some(unbound))
        .await
        .unwrap();
    assert_eq!(
        PolledMessages::from_bytes(response, strategy)
            .unwrap()
            .partition_id,
        RESYNC_REQUIRED_PARTITION_SENTINEL,
        "owner 0 must not outlive the membership"
    );
}

/// A member that left the group cannot store an offset through the attached session.
async fn assert_departed_commit_refused(
    data: &mut TcpStream,
    request: &mut RequestHeader,
    consumer: &Consumer,
    stream: &Identifier,
    topic: &Identifier,
    context: PartitionContext,
) {
    let offset_write = StoreConsumerOffsetRequest {
        consumer: consumer_to_wire(consumer).unwrap(),
        stream_id: identifier_to_wire(stream).unwrap(),
        topic_id: identifier_to_wire(topic).unwrap(),
        partition_id: Some(PARTITION_ID),
        offset: 0,
        ack: iggy_binary_protocol::AckLevel::Quorum,
    }
    .to_bytes();
    assert!(
        matches!(
            data_request(
                data,
                request,
                STORE_CONSUMER_OFFSET_CODE,
                &offset_write,
                Some(context)
            )
            .await,
            Err(IggyError::ConsumerGroupPartitionNotOwned(..))
        ),
        "a departed member must not commit through its attachment"
    );
}

/// Rejoins the group and polls until the partition installs an owner newer than the one of
/// `context`. Returns the context of that owner.
async fn rejoin_with_newer_owner(
    member: &IggyClient,
    stream: &Identifier,
    topic: &Identifier,
    consumer: &Consumer,
    context: PartitionContext,
) -> PartitionContext {
    member
        .join_consumer_group(stream, topic, &consumer.id)
        .await
        .unwrap();
    integration::harness::wait_for_consumer_group_assignment(
        member,
        stream,
        topic,
        &consumer.id,
        1,
        PRECONDITION_BUDGET,
    )
    .await;
    timeout(PRECONDITION_BUDGET, async {
        loop {
            match member
                .poll_messages(
                    stream,
                    topic,
                    PARTITION_ID,
                    consumer,
                    &PollingStrategy::first(),
                    PollOptions {
                        count: 1,
                        ..PollOptions::default()
                    },
                )
                .await
            {
                Ok(polled) if polled.context().owner_generation > context.owner_generation => {
                    break polled.context();
                }
                Ok(_)
                | Err(
                    IggyError::ConsumerGroupPartitionNotOwned(..) | IggyError::TransientNotAccepted,
                ) => {}
                Err(error) => panic!("poll failed after rejoining: {error:?}"),
            }
            sleep(PRECONDITION_POLL).await;
        }
    })
    .await
    .expect("rejoining must install a pollable owner within the routing budget")
}

/// Polls through the attached session until the logout of its parent session refuses it.
async fn await_logout_fenced(
    data: &mut TcpStream,
    request: &mut RequestHeader,
    poll: &[u8],
    context: PartitionContext,
) {
    timeout(PRECONDITION_BUDGET, async {
        loop {
            let result = data_request(data, request, POLL_MESSAGES_CODE, poll, Some(context)).await;
            if matches!(result, Err(IggyError::Unauthenticated)) {
                break;
            }
            assert!(
                result.is_ok() || matches!(result, Err(IggyError::TransientNotAccepted)),
                "unexpected response while logout replicates: {result:?}"
            );
            sleep(PRECONDITION_POLL).await;
        }
    })
    .await
    .expect("parent logout must fence the independent data session");
}
