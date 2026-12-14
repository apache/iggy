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

/// Long enough for the backups to miss `cluster.commit_busy_heartbeat_timeout` (5s by
/// default) and conclude an election.
const ELECTION_SETTLE: Duration = Duration::from_secs(15);

/// Long enough for the restarted node 0 to rejoin at the new view.
const REJOIN_SETTLE: Duration = Duration::from_secs(10);

/// Under the SDK's own `RESPONSE_READ_TIMEOUT` (30s), so this fires first and
/// names the failure. Above it the SDK's timeout always wins and the budget is
/// dead code.
const SEND_BUDGET: Duration = Duration::from_secs(20);

#[iggy_harness(cluster_nodes = 3)]
async fn given_metadata_view_moved_when_creating_topic_should_route_to_its_assigned_primary(
    harness: &mut TestHarness,
) {
    // Kill node 0: it is the view-0 primary of BOTH planes, so the metadata
    // plane must elect someone else. Nothing has been written yet, so no
    // partition group exists to move with it. Fixed waits rather than polling:
    // dialing a leaderless cluster blocks for the SDK's own budget, and a poll
    // loop that opens a fresh connection each round never converges.
    harness.kill_node(0).expect("kill node 0");
    sleep(ELECTION_SETTLE).await;
    harness.restart_node(0).expect("restart node 0");
    sleep(REJOIN_SETTLE).await;

    // Read through node 1: node 0 has only just restarted, and the roster read
    // is auth-gated, so it needs a node that can complete a login now.
    //
    // A SETUP PRECONDITION, not an invariant of the system. `primary_index` is
    // `view % replica_count` with no `Status::Normal` gate, so a cluster that
    // elected three times is back to advertising node 0 while perfectly
    // healthy. Polled rather than asserted once: the split this test is about
    // is only observable while the planes disagree, and one kill normally
    // lands view 1 immediately.
    let leader = {
        let deadline = Instant::now() + PRECONDITION_BUDGET;
        loop {
            let index = leader_node_index_via(harness, 1).await;
            if index != 0 {
                break index;
            }
            assert!(
                Instant::now() < deadline,
                "the metadata plane never settled on a leader other than node 0 within \
                 {PRECONDITION_BUDGET:?}; with the leader at node 0 both planes agree and \
                 the split this test is about cannot show"
            );
            sleep(PRECONDITION_POLL).await;
        }
    };

    // With no existing partitions, the placement tie goes to replica 0,
    // independently of the metadata primary elected above.
    let setup = harness
        .root_client_for_node(leader)
        .await
        .expect("root client on the metadata leader");
    setup
        .create_stream(STREAM_NAME, &StreamCreateOptions::default())
        .await
        .expect("create stream");
    let stream_id = Identifier::named(STREAM_NAME).expect("stream identifier");
    setup
        .create_topic(
            &stream_id,
            TOPIC_NAME,
            &TopicCreateOptions {
                partitions_count: Some(1),
                durability: Durability::Persisted,
                message_expiry: Some(IggyExpiry::NeverExpire),
                ..TopicCreateOptions::default()
            },
        )
        .await
        .expect("create topic");
    let topic_id = Identifier::named(TOPIC_NAME).expect("topic identifier");
    let partitioning = Partitioning::partition_id(PARTITION_ID);
    let route_client = connect_without_login(harness.node(leader).tcp_addr().unwrap()).await;
    route_client
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    let route = partition_route(&route_client, &stream_id, &topic_id, PARTITION_ID).await;
    assert_eq!(route.primary_replica, 0);
    assert_eq!(route.view, INITIAL_VIEW);

    // Where a client asking for node 0 actually ends up.
    let leader_address = harness
        .node(leader)
        .tcp_addr()
        .expect("the leader exposes a TCP endpoint")
        .to_string();
    let on_node_zero = harness
        .root_client_for_node(0)
        .await
        .expect("root client on node 0");
    let landed_on = on_node_zero.get_connection_info().await.server_address;

    // Asserted, not printed. `root_client_for_node` signs in, and sign-in ends
    // in the SDK's leader check, so this client is on the LEADER whatever node
    // it dialed. Pinning that down is what stops the send below from being
    // read as "node 0 accepted it": nothing here ever reaches node 0, and a
    // reader who assumes otherwise draws the opposite conclusion from a pass.
    assert_eq!(
        landed_on, leader_address,
        "a signed-in client follows the roster's leader, so one dialing node 0 must settle on \
         node {leader}; landing anywhere else means the redirect did not run and the send below \
         is testing a different node than this test claims"
    );

    // The session connection follows metadata leadership, while the write
    // must reach the independently assigned partition primary.
    let accepted_by_leader = send_once(&on_node_zero, &stream_id, &topic_id, &partitioning).await;
    assert!(
        accepted_by_leader.is_ok(),
        "node {leader} is advertised as the cluster leader, so a partition write sent there must \
         be accepted (or forwarded), got {accepted_by_leader:?}"
    );
}

/// Any node answers a partition route, so a client that reaches one node
/// learns where every partition is served. The nodes agree on the partition's
/// incarnation, count and primary. Send or poll permission is enough, and a
/// user with neither learns nothing.
#[iggy_harness(cluster_nodes = 3)]
async fn given_any_node_when_routing_a_partition_should_name_the_same_primary(
    harness: &mut TestHarness,
) {
    const PARTITIONS_COUNT: u32 = 2;
    const PASSWORD: &str = "route-password";
    const SENDER: &str = "route-sender";
    const POLLER: &str = "route-poller";
    const STRANGER: &str = "route-stranger";
    let leader = harness.node(0).tcp_addr().unwrap();
    let root = connect_without_login(leader).await;
    root.login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    root.create_stream(STREAM_NAME, &StreamCreateOptions::default())
        .await
        .unwrap();
    let stream = Identifier::named(STREAM_NAME).unwrap();
    root.create_topic(
        &stream,
        TOPIC_NAME,
        &TopicCreateOptions {
            partitions_count: Some(PARTITIONS_COUNT),
            message_expiry: Some(IggyExpiry::NeverExpire),
            ..TopicCreateOptions::default()
        },
    )
    .await
    .unwrap();
    let topic = Identifier::named(TOPIC_NAME).unwrap();
    for (name, global) in [
        (
            SENDER,
            GlobalPermissions {
                send_messages: true,
                ..GlobalPermissions::default()
            },
        ),
        (
            POLLER,
            GlobalPermissions {
                poll_messages: true,
                ..GlobalPermissions::default()
            },
        ),
        (STRANGER, GlobalPermissions::default()),
    ] {
        root.create_user(
            name,
            PASSWORD,
            UserStatus::Active,
            Some(Permissions {
                global,
                streams: None,
            }),
            &UserCreateOptions::default(),
        )
        .await
        .unwrap();
    }
    let route_request = GetPartitionRouteRequest {
        stream_id: identifier_to_wire(&stream).unwrap(),
        topic_id: identifier_to_wire(&topic).unwrap(),
        partition_id: PARTITION_ID,
    }
    .to_bytes();

    let stranger = connect_without_login(leader).await;
    stranger.login_user(STRANGER, PASSWORD).await.unwrap();
    let refused = stranger
        .send_raw_with_response(GET_PARTITION_ROUTE_CODE, route_request.clone())
        .await;
    assert!(
        matches!(refused, Err(IggyError::Unauthorized)),
        "a user without send or poll permission must not learn the route, got {refused:?}"
    );

    let mut routes = Vec::new();
    for name in [SENDER, POLLER] {
        let member = connect_without_login(leader).await;
        member.login_user(name, PASSWORD).await.unwrap();
        let binding = BindSessionRequest {
            version_info: ClientVersionInfo {
                protocol_version: IGGY_PROTOCOL_VERSION,
                sdk_name: WireName::new("routing-test").unwrap(),
                sdk_version: WireName::new("1.0.0").unwrap(),
            },
            identity: member.session_identity().await.unwrap(),
            bind_secret: member.session_bind_secret().await.unwrap(),
        };
        let mut request = RequestHeader {
            client: binding.identity.client_id,
            session: binding.identity.session,
            request: RAW_REQUEST_START,
            ..Default::default()
        };
        for node in 0..harness.cluster_size() {
            let mut data = raw_tcp::connect_to(harness.node(node).tcp_addr().unwrap()).await;
            data_request(
                &mut data,
                &mut request,
                BIND_SESSION_CODE,
                &binding.to_bytes(),
                None,
            )
            .await
            .unwrap();
            // A node creates its replica of a new partition after it applies
            // the topic, and answers transient until then.
            let route = timeout(PRECONDITION_BUDGET, async {
                loop {
                    match data_request(
                        &mut data,
                        &mut request,
                        GET_PARTITION_ROUTE_CODE,
                        &route_request,
                        None,
                    )
                    .await
                    {
                        Ok(reply) => break PartitionRouteResponse::decode_from(&reply).unwrap(),
                        Err(IggyError::TransientNotAccepted) => sleep(PRECONDITION_POLL).await,
                        Err(error) => panic!("node {node} refused the route for {name}: {error:?}"),
                    }
                }
            })
            .await
            .unwrap_or_else(|_| panic!("node {node} never routed the partition for {name}"));
            routes.push((node, name, route));
        }
    }

    let (_, _, first) = &routes[0];
    assert_ne!(
        first.incarnation, 0,
        "a created partition has an incarnation"
    );
    assert_eq!(first.partitions_count, PARTITIONS_COUNT);
    assert!(usize::from(first.primary_replica) < harness.cluster_size());
    for (node, name, route) in &routes {
        assert_eq!(
            (
                route.incarnation,
                route.partitions_count,
                route.view,
                route.primary_replica
            ),
            (
                first.incarnation,
                first.partitions_count,
                first.view,
                first.primary_replica
            ),
            "node {node} answered {name} with a different route"
        );
        assert!(
            route.metadata_op > 0,
            "node {node} applied the topic, so its route reports a metadata op"
        );
    }
}

/// One send, bounded. The SDK replays `TransientNotAccepted` and then hands the
/// request to its failover path, which re-reads the same roster and returns to
/// the same wrong node, so with the defect present the send burns its whole
/// budget. The timeout fires before the SDK's own and names which it was.
async fn send_once(
    client: &IggyClient,
    stream_id: &Identifier,
    topic_id: &Identifier,
    partitioning: &Partitioning,
) -> Result<(), String> {
    let mut messages = vec![message("probe")];
    match tokio::time::timeout(
        SEND_BUDGET,
        client.send_messages(stream_id, topic_id, partitioning, &mut messages),
    )
    .await
    {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(error)) => Err(format!("{error:?}")),
        Err(_) => Err(format!(
            "no answer within {SEND_BUDGET:?} (client livelocked)"
        )),
    }
}
