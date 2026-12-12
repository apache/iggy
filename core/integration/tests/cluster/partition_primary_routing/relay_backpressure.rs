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

/// The hop target's budget for the relays it serves, and each credential's
/// share of it, as the server sizes them.
const RELAY_TARGET_BUDGET: usize = 128;

const RELAY_TARGET_SHARE: usize = 32;

const RELAY_TARGET_NODE: usize = 1;

const RELAY_TARGET_PARTITION: u32 = 1;

/// The longest budget a hop target grants a relay: its own request deadline.
const RELAY_BUDGET: Duration = Duration::from_secs(10);

/// Declared by a stalled upload, which never sends it in full.
const STALLED_BODY_LENGTH: usize = 1024;

/// How late a stalled upload may end on a loaded machine.
const DEADLINE_SLACK: Duration = Duration::from_secs(10);

/// A node's outbound relay slots, shared by its metadata and partition relays,
/// and the longest it relays a metadata request, as the server sizes them.
const FORWARD_SLOTS: u64 = 128;

const FORWARD_DEADLINE: Duration = Duration::from_secs(30);

const REQUESTS_METRIC: &str = "http_requests_total";

const RELAY_PROBE_INTERVAL: Duration = Duration::from_millis(100);

const RELAY_FORGER: &str = "relay-forger";

const RELAY_FORGER_PASSWORD: &str = "relay-forger-password";

/// The node that relays the caller's request to the hop target.
const RELAY_ENTRY_NODE: usize = 2;

/// Lets forged relays reach the hop target before the genuine ones.
const FORGED_HEAD_START: Duration = Duration::from_secs(1);

/// How long a relay for an op the cluster has not committed must stay held.
const HOLD_PROBE: Duration = Duration::from_secs(1);

const HELD_PAYLOAD: &str = "held-for-a-fresh-op";

/// Created to commit the op a held relay waits for.
const FRONTIER_STREAM: &str = "moves-the-metadata-frontier";

/// A hop target serves relays from a budget of their own. Stalled relayed
/// uploads that hold every slot leave the node's own relays flowing, a caller
/// that hangs up frees its slots at once, and the rest end at the deadline.
#[iggy_harness(cluster_nodes = 3, server(
    http.jwt.encoding_secret = "0123456789abcdef0123456789abcdef",
    http.jwt.decoding_secret = "0123456789abcdef0123456789abcdef"
))]
async fn given_stalled_http_relay_uploads_when_every_target_slot_is_held_should_keep_relaying_and_free_them(
    harness: &mut TestHarness,
) {
    let route = relay_route(spread_relay_target(harness).await, 0);
    let http = HttpClient::login_root_no_redirect(node_url(harness, RELAY_TARGET_NODE)).await;
    let mut tokens = Vec::new();
    for _ in 0..=RELAY_TARGET_BUDGET / RELAY_TARGET_SHARE {
        let session = http
            .login(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
            .await;
        tokens.push(session.token);
    }
    let (fresh, stalling) = tokens
        .split_last()
        .expect("one credential per share, plus one");
    let (cancelled, waiting) = stalling.split_last().expect("credentials that stall");
    let address = harness
        .node(RELAY_TARGET_NODE)
        .http_addr()
        .expect("hop target HTTP address");
    // The credential that hangs up opens last, so its deadline comes last too.
    let opened = Instant::now();
    let mut uploads = Vec::with_capacity(RELAY_TARGET_BUDGET);
    for token in waiting.iter().chain([cancelled]) {
        for _ in 0..RELAY_TARGET_SHARE {
            uploads.push(stalled_relay_upload(address, token, &route).await);
        }
    }

    timeout(PRECONDITION_BUDGET, async {
        loop {
            let (status, body) = relayed_poll(&http, fresh, &route).await;
            if status == StatusCode::SERVICE_UNAVAILABLE && body.contains("relay_target_busy") {
                break;
            }
            assert_eq!(
                status,
                StatusCode::OK,
                "relayed poll before the budget fills: {body}"
            );
            sleep(RELAY_PROBE_INTERVAL).await;
        }
    })
    .await
    .expect("the stalled uploads must hold every hop-target slot");
    let (status, body) = relayed_poll(&http, cancelled, &route).await;
    assert_eq!(
        status,
        StatusCode::TOO_MANY_REQUESTS,
        "saturated credential: {body}"
    );
    assert!(body.contains("too_many_relayed_requests"), "{body}");

    let response = http
        .post_json(
            "/streams",
            &serde_json::json!({ "name": "created-while-every-target-slot-is-held" }),
        )
        .await;
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "control-plane relay from the hop target"
    );
    let response = http
        .client
        .post(http.url(&format!(
            "/streams/{STREAM_NAME}/topics/{TOPIC_NAME}/messages"
        )))
        .bearer_auth(&http.token)
        .json(&send_body(RELAYED_PAYLOADS[0]))
        .send()
        .await
        .expect("partition relay from the hop target");
    assert_eq!(
        response.status(),
        StatusCode::CREATED,
        "partition relay from the hop target"
    );

    drop(uploads.split_off(uploads.len() - RELAY_TARGET_SHARE));
    timeout(PRECONDITION_BUDGET, async {
        loop {
            let (status, body) = relayed_poll(&http, cancelled, &route).await;
            if status == StatusCode::OK {
                break;
            }
            assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{body}");
            sleep(RELAY_PROBE_INTERVAL).await;
        }
    })
    .await
    .expect("a caller hanging up mid-body must free its slots");
    let mut unread = [0; 1];
    assert!(
        matches!(
            uploads[0].try_read(&mut unread),
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock
        ),
        "the slots must be freed by the hang-up, before any deadline"
    );

    for upload in uploads {
        let answer = timeout(
            (opened + RELAY_BUDGET + DEADLINE_SLACK).saturating_duration_since(Instant::now()),
            stalled_answer(upload),
        )
        .await
        .expect("a stalled upload must end at its deadline");
        assert!(answer.starts_with("HTTP/1.1 503"), "{answer}");
        assert!(
            answer.contains(&format!(
                "\"id\":{}",
                IggyError::TransientNotAccepted.as_code()
            )),
            "{answer}"
        );
    }
    let (status, body) = relayed_poll(&http, fresh, &route).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "every slot must be free again: {body}"
    );
}

/// A metadata backup relays control-plane writes and partition requests from
/// one pool of outbound slots. Control-plane uploads that stall mid-body take
/// no slot, so the node's partition relays keep flowing, and each stalled
/// upload ends at the relay deadline.
#[iggy_harness(cluster_nodes = 3, server(
    http.jwt.encoding_secret = "0123456789abcdef0123456789abcdef",
    http.jwt.decoding_secret = "0123456789abcdef0123456789abcdef"
))]
async fn given_stalled_http_metadata_uploads_when_they_match_the_forward_slots_should_keep_relaying_and_end_them(
    harness: &mut TestHarness,
) {
    spread_relay_target(harness).await;
    let http = HttpClient::login_root_no_redirect(node_url(harness, RELAY_TARGET_NODE)).await;
    let address = harness
        .node(RELAY_TARGET_NODE)
        .http_addr()
        .expect("metadata backup HTTP address");
    let counted = counter(&metrics(&http).await, REQUESTS_METRIC);
    let opened = Instant::now();
    let mut uploads = Vec::new();
    for _ in 0..FORWARD_SLOTS {
        uploads.push(
            stalled_upload(
                address,
                "/streams",
                &format!("authorization: Bearer {}\r\n", http.token),
            )
            .await,
        );
    }
    // Each scrape counts itself too.
    timeout(PRECONDITION_BUDGET, async {
        for scrapes in 1.. {
            if counter(&metrics(&http).await, REQUESTS_METRIC) >= counted + FORWARD_SLOTS + scrapes
            {
                break;
            }
            sleep(RELAY_PROBE_INTERVAL).await;
        }
    })
    .await
    .expect("the metadata backup must take the head of every stalled upload");

    let response = http
        .client
        .post(http.url(&format!(
            "/streams/{STREAM_NAME}/topics/{TOPIC_NAME}/messages"
        )))
        .bearer_auth(&http.token)
        .json(&send_body(RELAYED_PAYLOADS[0]))
        .send()
        .await
        .expect("partition relay from the metadata backup");
    let (status, body) = status_and_body(response).await;
    assert_eq!(
        status,
        StatusCode::CREATED,
        "partition relay while control-plane uploads stall: {body}"
    );

    for upload in uploads {
        let answer = timeout(
            (opened + FORWARD_DEADLINE + DEADLINE_SLACK).saturating_duration_since(Instant::now()),
            stalled_answer(upload),
        )
        .await
        .expect("a stalled upload must end at its deadline");
        assert!(answer.starts_with("HTTP/1.1 503"), "{answer}");
        assert!(
            answer.contains(&format!(
                "\"id\":{}",
                IggyError::TransientNotAccepted.as_code()
            )),
            "{answer}"
        );
    }
}

/// A client cannot pose as a relay. Forged relay fields that ask the hop
/// target to hold for a metadata op the cluster never reaches take no slot and
/// no hold, so the relays to and from the node keep flowing. A genuine relay
/// for an op the cluster has not committed yet still holds until the hop
/// target applies it, then is served.
#[iggy_harness(cluster_nodes = 3, server(
    http.jwt.encoding_secret = "0123456789abcdef0123456789abcdef",
    http.jwt.decoding_secret = "0123456789abcdef0123456789abcdef"
))]
async fn given_forged_http_relays_when_flooding_a_partition_primary_should_refuse_them_without_a_hold(
    harness: &mut TestHarness,
) {
    let incarnation = spread_relay_target(harness).await;
    let admin = connect_without_login(harness.node(0).tcp_addr().unwrap()).await;
    admin
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    admin
        .create_user(
            RELAY_FORGER,
            RELAY_FORGER_PASSWORD,
            UserStatus::Active,
            None,
            &UserCreateOptions::default(),
        )
        .await
        .expect("create a user without permissions");
    let root = HttpClient::login_root_no_redirect(node_url(harness, RELAY_TARGET_NODE)).await;
    // The hop target verifies the forger's bearer only once it applied the user.
    let forger = timeout(PRECONDITION_BUDGET, async {
        loop {
            let response = root
                .client
                .post(root.url("/users/login"))
                .json(&serde_json::json!({
                    "username": RELAY_FORGER,
                    "password": RELAY_FORGER_PASSWORD,
                }))
                .send()
                .await
                .expect("login request");
            if response.status().is_success() {
                break root.with_token(access_token(response).await);
            }
            sleep(PRECONDITION_POLL).await;
        }
    })
    .await
    .expect("the hop target must apply the new user");
    let entry = HttpClient::login_root_no_redirect(node_url(harness, RELAY_ENTRY_NODE)).await;
    let send_path = format!("/streams/{STREAM_NAME}/topics/{TOPIC_NAME}/messages");
    let unreachable_frontier = relay_route(incarnation, u64::MAX);
    let proof_of_another_route =
        fresh_relay_proof("POST", &send_path, &relay_route(incarnation, 0));
    let forged = (0..RELAY_TARGET_BUDGET).map(|index| {
        let request = forger
            .client
            .post(forger.url(&send_path))
            .bearer_auth(&forger.token)
            .header(FORWARDED_HEADER, "1")
            .header(PARTITION_ROUTE_HEADER, &unreachable_frontier)
            .json(&send_body_to(RELAY_TARGET_PARTITION, "forged"));
        if index % 2 == 0 {
            request.send()
        } else {
            request
                .header(RELAY_PROOF_HEADER, &proof_of_another_route)
                .send()
        }
    });

    let started = Instant::now();
    let (forged, (to_target, from_target)) =
        tokio::join!(futures::future::join_all(forged), async {
            sleep(FORGED_HEAD_START).await;
            let to_target = entry
                .client
                .post(entry.url(&send_path))
                .bearer_auth(&entry.token)
                .json(&send_body_to(RELAY_TARGET_PARTITION, RELAYED_PAYLOADS[0]))
                .send()
                .await
                .expect("relay to the hop target");
            let from_target = root
                .client
                .post(root.url(&send_path))
                .bearer_auth(&root.token)
                .json(&send_body(RELAYED_PAYLOADS[1]))
                .send()
                .await
                .expect("relay from the hop target");
            (to_target, from_target)
        },);
    for response in forged {
        let (status, body) = status_and_body(response.expect("forged relay")).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "forged relay: {body}");
    }
    assert!(
        started.elapsed() < RELAY_BUDGET,
        "no forged relay may hold for its metadata op"
    );
    let (status, body) = status_and_body(to_target).await;
    assert_eq!(
        status,
        StatusCode::CREATED,
        "relay to the hop target: {body}"
    );
    let (status, body) = status_and_body(from_target).await;
    assert_eq!(
        status,
        StatusCode::CREATED,
        "relay from the hop target: {body}"
    );

    let leader = leader_node_index_via(harness, RELAY_TARGET_NODE).await;
    let leader_http = HttpClient::login_root_no_redirect(node_url(harness, leader)).await;
    let committed = applied_op(&leader_http.get("/streams").await);
    let next_op = relay_route(incarnation, committed + 1);
    let held = tokio::spawn(
        root.client
            .post(root.url(&send_path))
            .bearer_auth(&root.token)
            .header(FORWARDED_HEADER, "1")
            .header(PARTITION_ROUTE_HEADER, &next_op)
            .header(
                RELAY_PROOF_HEADER,
                fresh_relay_proof("POST", &send_path, &next_op),
            )
            .json(&send_body_to(RELAY_TARGET_PARTITION, HELD_PAYLOAD))
            .send(),
    );
    sleep(HOLD_PROBE).await;
    assert!(
        !held.is_finished(),
        "a genuine relay must hold for an op the cluster has not committed"
    );
    let response = leader_http
        .post_json("/streams", &serde_json::json!({ "name": FRONTIER_STREAM }))
        .await;
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "commit the op the held relay waits for"
    );
    let response = held.await.expect("held relay task").expect("held relay");
    let served_at = response
        .status()
        .is_success()
        .then(|| applied_op(&response));
    let (status, body) = status_and_body(response).await;
    assert_eq!(status, StatusCode::CREATED, "held relay: {body}");
    assert!(
        served_at > Some(committed),
        "the hop target must serve the held relay only after applying its op"
    );
}

/// A caller can name any metadata op in the context of its request, and a hop
/// target holds a relay until it applied the op of its route. The contacted
/// node relays only an op it applied, so requests that name an op the cluster
/// never reaches wait there, relay nothing and take no hop-target slot: the
/// hop target still admits a relay of the same credential.
#[iggy_harness(cluster_nodes = 3, server(
    http.jwt.encoding_secret = "0123456789abcdef0123456789abcdef",
    http.jwt.decoding_secret = "0123456789abcdef0123456789abcdef"
))]
async fn given_contexts_naming_an_unreached_op_when_relaying_should_hold_them_on_the_contacted_node(
    harness: &mut TestHarness,
) {
    let incarnation = spread_relay_target(harness).await;
    let entry = HttpClient::login_root_no_redirect(node_url(harness, RELAY_ENTRY_NODE)).await;
    let send_url = entry.url(&format!(
        "/streams/{STREAM_NAME}/topics/{TOPIC_NAME}/messages"
    ));
    let unreached_body = SendMessages {
        context: Some(PartitionContext {
            incarnation,
            owner_generation: 0,
            metadata_op: u64::MAX,
        }),
        ..send_body_to(RELAY_TARGET_PARTITION, "names-an-unreached-op")
    };
    let send = |body: &SendMessages| {
        entry
            .client
            .post(&send_url)
            .bearer_auth(&entry.token)
            .json(body)
            .send()
    };

    let before = RoutingCost::of(&entry).await;
    let (unreached, admitted) = tokio::join!(
        futures::future::join_all((0..RELAY_TARGET_SHARE).map(|_| send(&unreached_body))),
        async {
            sleep(FORGED_HEAD_START).await;
            send(&send_body_to(RELAY_TARGET_PARTITION, RELAYED_PAYLOADS[0]))
                .await
                .expect("relay of the same credential")
        },
    );
    let (status, body) = status_and_body(admitted).await;
    assert_eq!(
        status,
        StatusCode::CREATED,
        "relay of the same credential: {body}"
    );
    for response in unreached {
        let (status, body) = status_and_body(response.expect("send naming an unreached op")).await;
        assert_eq!(
            status,
            StatusCode::SERVICE_UNAVAILABLE,
            "send naming an unreached op: {body}"
        );
        let error: serde_json::Value = serde_json::from_str(&body).expect("decode the error body");
        assert_eq!(error["id"], IggyError::TransientNotAccepted.as_code());
    }
    assert_eq!(
        RoutingCost::of(&entry).await.since(before).relays,
        1,
        "the contacted node must not relay an op it has not applied"
    );
}

/// A three-partition topic places partition N on node N while node 0 stays
/// the metadata primary, so node 1 serves partition 1 and relays partition 0
/// and every control-plane write. Returns the incarnation of partition 1.
async fn spread_relay_target(harness: &TestHarness) -> u64 {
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
    let topic = Identifier::named(TOPIC_NAME).unwrap();
    let options = TopicCreateOptions {
        partitions_count: Some(SPREAD_PARTITIONS),
        message_expiry: Some(IggyExpiry::NeverExpire),
        ..TopicCreateOptions::default()
    };
    client
        .create_topic(&stream, TOPIC_NAME, &options)
        .await
        .unwrap();
    let relayed = partition_route(&client, &stream, &topic, PARTITION_ID).await;
    assert_eq!(relayed.primary_replica, 0);
    let served = partition_route(&client, &stream, &topic, RELAY_TARGET_PARTITION).await;
    assert_eq!(usize::from(served.primary_replica), RELAY_TARGET_NODE);
    assert_ne!(
        leader_node_index_via(harness, RELAY_TARGET_NODE).await,
        RELAY_TARGET_NODE
    );
    served.incarnation
}

/// The route a relay of partition 1 carries, with the longest budget a hop
/// target grants.
fn relay_route(incarnation: u64, metadata_op: u64) -> String {
    format!(
        "{RELAY_TARGET_PARTITION},{incarnation},0,{metadata_op},0,{}",
        RELAY_BUDGET.as_millis()
    )
}

fn send_body_to(partition_id: u32, payload: &str) -> SendMessages {
    SendMessages {
        partitioning: Partitioning::partition_id(partition_id),
        ..send_body(payload)
    }
}

/// Poll partition 1 on node 1 as a relay carrying `route`.
async fn relayed_poll(http: &HttpClient, token: &str, route: &str) -> (StatusCode, String) {
    let path_and_query = format!(
        "/streams/{STREAM_NAME}/topics/{TOPIC_NAME}/messages?consumer_id={RELAY_CONSUMER_ID}\
         &partition_id={RELAY_TARGET_PARTITION}&kind=offset&value=0&count=1&auto_commit=false"
    );
    let response = http
        .client
        .get(http.url(&path_and_query))
        .bearer_auth(token)
        .header(FORWARDED_HEADER, "1")
        .header(PARTITION_ROUTE_HEADER, route)
        .header(
            RELAY_PROOF_HEADER,
            fresh_relay_proof("GET", &path_and_query, route),
        )
        .send()
        .await
        .expect("relayed poll");
    status_and_body(response).await
}

/// Send the head of a relayed send and the first byte of its body, then stall.
async fn stalled_relay_upload(address: SocketAddr, token: &str, route: &str) -> TcpStream {
    let path = format!("/streams/{STREAM_NAME}/topics/{TOPIC_NAME}/messages");
    let proof = fresh_relay_proof("POST", &path, route);
    stalled_upload(
        address,
        &path,
        &format!(
            "authorization: Bearer {token}\r\n{FORWARDED_HEADER}: 1\r\n\
             {PARTITION_ROUTE_HEADER}: {route}\r\n{RELAY_PROOF_HEADER}: {proof}\r\n"
        ),
    )
    .await
}

/// Send the head of a POST to `path` with `headers`, each line ended by CRLF,
/// and the first byte of its body, then stall.
async fn stalled_upload(address: SocketAddr, path: &str, headers: &str) -> TcpStream {
    let mut upload = TcpStream::connect(address)
        .await
        .expect("connect to the node");
    let head = format!(
        "POST {path} HTTP/1.1\r\nhost: {address}\r\n{headers}\
         content-type: application/json\r\ncontent-length: {STALLED_BODY_LENGTH}\r\n\r\n{{"
    );
    upload
        .write_all(head.as_bytes())
        .await
        .expect("send the head of an upload");
    upload
}

/// The hop target's answer to a stalled upload. It closes the connection after
/// answering, because the rest of the body never comes; a reset after the
/// answer leaves what was read.
async fn stalled_answer(mut upload: TcpStream) -> String {
    let mut answer = Vec::new();
    let _ = upload.read_to_end(&mut answer).await;
    String::from_utf8_lossy(&answer).into_owned()
}
