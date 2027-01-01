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
use crate::cluster::metadata_membership::use_dns_roster;

/// The `<view>,<replica>` a hop target's `NotPrimary` names as its primary.
const PARTITION_PRIMARY_HEADER: &str = "iggy-partition-primary";

/// Partition 0 at incarnation 1, owner generation 0 and metadata op 0, with
/// 5 s left. Every replica applied op 0, so the metadata hold ends at once.
const ROUTE_AT_FIRST_OP: &str = "0,1,0,0,0,5000";

const METADATA_FLOOR_PATH: &str = "/cluster/metadata-floor";

const FLOOR_STREAM: &str = "moves-the-commit-floor";

/// Every partition request an HTTP caller sends to a backup runs on the
/// partition primary: the backup chooses the partition and relays the request.
#[iggy_harness(cluster_nodes = 3, server(
    metadata.journal_slots = "256",
    http.jwt.encoding_secret = "0123456789abcdef0123456789abcdef",
    http.jwt.decoding_secret = "0123456789abcdef0123456789abcdef"
))]
async fn given_split_primaries_when_http_calls_a_partition_backup_should_serve_on_the_primary(
    harness: &mut TestHarness,
) {
    let (partition_primary, backup, _) = seed_split_primaries(harness).await;
    assert_ne!(partition_primary, backup);
    let http = HttpClient::login_root_no_redirect(node_url(harness, backup)).await;
    let messages = http.url(&format!(
        "/streams/{STREAM_NAME}/topics/{TOPIC_NAME}/messages"
    ));
    // The relay copies the partition primary's applied op onto each response.
    let mut primary_applied_op = 0;
    for (payload, query, status) in [
        (RELAYED_PAYLOADS[0], "", StatusCode::CREATED),
        (RELAYED_PAYLOADS[1], "?ack=none", StatusCode::ACCEPTED),
    ] {
        let response = http
            .client
            .post(format!("{messages}{query}"))
            .bearer_auth(&http.token)
            .json(&send_body(payload))
            .send()
            .await
            .expect("send request");
        assert_eq!(response.status(), status, "send{query} on a backup");
        primary_applied_op = primary_applied_op.max(applied_op(&response));
    }

    let expected: Vec<&str> = GROUP_PAYLOADS.into_iter().chain(RELAYED_PAYLOADS).collect();
    let poll = format!(
        "{messages}?consumer_id={RELAY_CONSUMER_ID}&partition_id={PARTITION_ID}\
         &kind=offset&value=0&count={}&auto_commit=false",
        expected.len() + 1
    );
    let polled = timeout(GROUP_POLL_BUDGET, async {
        loop {
            let response = http
                .client
                .get(&poll)
                .bearer_auth(&http.token)
                .send()
                .await
                .expect("poll request");
            assert_eq!(response.status(), StatusCode::OK, "poll on a backup");
            let polled: PolledMessages = response.json().await.expect("decode PolledMessages");
            if polled.messages.len() >= expected.len() {
                break polled;
            }
            sleep(PRECONDITION_POLL).await;
        }
    })
    .await
    .expect("the unacknowledged send must commit on the partition primary");
    let payloads: Vec<&[u8]> = polled
        .messages
        .iter()
        .map(|message| message.payload.as_ref())
        .collect();
    let expected: Vec<&[u8]> = expected.iter().map(|payload| payload.as_bytes()).collect();
    assert_eq!(payloads, expected);
    assert!(
        polled.context().metadata_op >= primary_applied_op,
        "the relayed poll context {:?} must cover the primary's applied op {primary_applied_op}",
        polled.context()
    );

    let offsets = http.url(&format!(
        "/streams/{STREAM_NAME}/topics/{TOPIC_NAME}/consumer-offsets"
    ));
    let offset = format!("{offsets}?consumer_id={RELAY_CONSUMER_ID}&partition_id={PARTITION_ID}");
    let store = StoreConsumerOffset {
        context: None,
        consumer: Consumer::new(Identifier::numeric(RELAY_CONSUMER_ID).unwrap()),
        partition_id: Some(PARTITION_ID),
        offset: 1,
    };
    let response = http
        .client
        .put(&offsets)
        .bearer_auth(&http.token)
        .json(&store)
        .send()
        .await
        .expect("store offset request");
    assert_eq!(
        response.status(),
        StatusCode::NO_CONTENT,
        "store on a backup"
    );
    pause_node(harness, partition_primary, true);
    let (response, poll_response, ()) = tokio::join!(
        http.client.get(&offset).bearer_auth(&http.token).send(),
        http.client.get(&poll).bearer_auth(&http.token).send(),
        async {
            wait_for_queued_relays(harness, partition_primary, 2).await;
            pause_node(harness, partition_primary, false);
        },
    );
    let poll_response = poll_response.expect("relayed poll request");
    assert_eq!(poll_response.status(), StatusCode::OK);
    let relayed: PolledMessages = poll_response.json().await.expect("decode relayed poll");
    assert_eq!(relayed.messages.len(), expected.len());
    let response = response.expect("relayed get offset request");
    assert_eq!(response.status(), StatusCode::OK, "get on a backup");
    let info: ConsumerOffsetInfo = response.json().await.expect("decode ConsumerOffsetInfo");
    assert_eq!(info.stored_offset, store.offset);
    let response = http
        .client
        .delete(format!(
            "{offsets}/{RELAY_CONSUMER_ID}?partition_id={PARTITION_ID}"
        ))
        .bearer_auth(&http.token)
        .send()
        .await
        .expect("delete offset request");
    assert_eq!(
        response.status(),
        StatusCode::NO_CONTENT,
        "delete on a backup"
    );
    let response = http
        .client
        .get(&offset)
        .bearer_auth(&http.token)
        .send()
        .await
        .expect("get offset request after delete");
    assert_eq!(response.status(), StatusCode::NOT_FOUND, "deleted offset");
}

/// The node that receives a partition request serves it through its owner's
/// primary gate first. The partition primary serves every request without a
/// relay, and looks itself up only once, before the caller's first write
/// Registers a session there. A backup looks the primary up and relays once,
/// a read after its owner refused and a write before it Registers anything,
/// and the hop target serves the relay without a lookup, under the one
/// session it Registers for the caller.
#[iggy_harness(cluster_nodes = 3, server(
    metadata.journal_slots = "256",
    http.jwt.encoding_secret = "0123456789abcdef0123456789abcdef",
    http.jwt.decoding_secret = "0123456789abcdef0123456789abcdef"
))]
async fn given_split_primaries_when_http_calls_each_node_should_relay_only_from_a_backup(
    harness: &mut TestHarness,
) {
    let (partition_primary, backup, _) = seed_split_primaries(harness).await;
    assert_ne!(partition_primary, backup);
    let primary_http =
        HttpClient::login_root_no_redirect(node_url(harness, partition_primary)).await;
    let backup_http = HttpClient::login_root_no_redirect(node_url(harness, backup)).await;

    let before = RoutingCost::of(&primary_http).await;
    let requests = call_every_partition_route(&primary_http).await;
    assert_eq!(
        RoutingCost::of(&primary_http).await.since(before),
        RoutingCost {
            probes: 1,
            session_registers: 1,
            ..RoutingCost::default()
        },
        "{requests} requests on the partition primary"
    );

    let target_before = RoutingCost::of(&primary_http).await;
    let before = RoutingCost::of(&backup_http).await;
    let requests = call_every_partition_route(&backup_http).await;
    assert_eq!(
        RoutingCost::of(&backup_http).await.since(before),
        RoutingCost {
            probes: requests,
            relays: requests,
            ..RoutingCost::default()
        },
        "{requests} requests on a backup: one lookup and one relay each, and no Register"
    );
    assert_eq!(
        RoutingCost::of(&primary_http).await.since(target_before),
        RoutingCost {
            session_registers: 1,
            ..RoutingCost::default()
        },
        "the hop target serves each relay without a lookup"
    );
}

/// A linearizable poll on a node that is not the metadata primary is served at
/// or above the metadata primary's commit floor instead of redirected to it.
/// The node misses the commit while it is paused, so only its hold for the
/// floor makes the answer cover the commit. The partition primary serves the
/// poll itself and another backup relays it once. Only a cluster node reads
/// the floor.
#[iggy_harness(cluster_nodes = 3, manual_start, server(
    metadata.journal_slots = "256",
    http.jwt.encoding_secret = "0123456789abcdef0123456789abcdef",
    http.jwt.decoding_secret = "0123456789abcdef0123456789abcdef"
))]
async fn given_split_primaries_when_polling_linearizable_off_the_metadata_primary_should_serve_at_the_commit_floor(
    harness: &mut TestHarness,
) {
    use_dns_roster(harness);
    harness.start().await.expect("start DNS voters");
    let (partition_primary, metadata_primary, _) = seed_split_primaries(harness).await;
    let other_backup = (0..harness.cluster_size())
        .find(|node| ![partition_primary, metadata_primary].contains(node))
        .expect("a node that is neither primary");
    let leader = HttpClient::login_root_no_redirect(node_url(harness, metadata_primary)).await;
    let poll = format!(
        "/streams/{STREAM_NAME}/topics/{TOPIC_NAME}/messages?consumer_id={RELAY_CONSUMER_ID}\
         &partition_id={PARTITION_ID}&kind=offset&value=0&count={}&auto_commit=false\
         &consistency=linearizable",
        GROUP_PAYLOADS.len()
    );
    let mut committed = 0;
    for (node, relays) in [(partition_primary, 0), (other_backup, 1)] {
        let http = HttpClient::login_root_no_redirect(node_url(harness, node)).await;
        let before = RoutingCost::of(&http).await;
        pause_node(harness, node, true);
        let response = leader
            .post_json(
                "/streams",
                &serde_json::json!({ "name": format!("{FLOOR_STREAM}-{node}") }),
            )
            .await;
        assert_eq!(
            response.status(),
            StatusCode::OK,
            "commit an op node {node} has not applied"
        );
        committed = applied_op(&response);
        let (response, ()) = tokio::join!(
            http.client
                .get(http.url(&poll))
                .bearer_auth(&http.token)
                .send(),
            async {
                wait_for_queued_relays(harness, node, 1).await;
                pause_node(harness, node, false);
            },
        );
        let (status, body) = status_and_body(response.expect("linearizable poll")).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "linearizable poll on node {node}: {body}"
        );
        let polled: PolledMessages = serde_json::from_str(&body).expect("decode PolledMessages");
        assert_eq!(polled.messages.len(), GROUP_PAYLOADS.len());
        assert!(
            polled.context().metadata_op >= committed,
            "the poll on node {node} served at {:?}, below the committed op {committed}",
            polled.context()
        );
        assert_eq!(
            RoutingCost::of(&http).await.since(before),
            RoutingCost {
                probes: relays,
                relays,
                floor_reads: 1,
                session_registers: 0,
            },
            "linearizable poll on node {node}"
        );
    }

    let before = RoutingCost::of(&leader).await;
    let response = leader.get(&poll).await;
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "linearizable poll on the leader"
    );
    assert_eq!(
        RoutingCost::of(&leader).await.since(before),
        RoutingCost {
            probes: 1,
            relays: 1,
            ..RoutingCost::default()
        },
        "the metadata primary reads no floor"
    );

    let floor = leader.url(METADATA_FLOOR_PATH);
    let response = leader
        .client
        .get(&floor)
        .bearer_auth(&leader.token)
        .send()
        .await
        .expect("unproven floor read");
    assert_eq!(
        response.status(),
        StatusCode::FORBIDDEN,
        "unproven floor read"
    );
    let response = leader
        .client
        .get(&floor)
        .header(
            RELAY_PROOF_HEADER,
            fresh_relay_proof("GET", METADATA_FLOOR_PATH, ""),
        )
        .send()
        .await
        .expect("proven floor read");
    assert_eq!(
        response.status(),
        StatusCode::NO_CONTENT,
        "proven floor read"
    );
    assert!(applied_op(&response) >= committed);
}

/// Send, poll, and store, read and delete an offset through `http`, each
/// answered as the partition primary answers it. Returns the request count.
async fn call_every_partition_route(http: &HttpClient) -> u64 {
    let messages = http.url(&format!(
        "/streams/{STREAM_NAME}/topics/{TOPIC_NAME}/messages"
    ));
    let offsets = http.url(&format!(
        "/streams/{STREAM_NAME}/topics/{TOPIC_NAME}/consumer-offsets"
    ));
    let store = StoreConsumerOffset {
        context: None,
        consumer: Consumer::new(Identifier::numeric(RELAY_CONSUMER_ID).unwrap()),
        partition_id: Some(PARTITION_ID),
        offset: 0,
    };
    let requests = [
        (
            http.client
                .post(&messages)
                .json(&send_body(RELAYED_PAYLOADS[0])),
            StatusCode::CREATED,
        ),
        (
            http.client.get(format!(
                "{messages}?consumer_id={RELAY_CONSUMER_ID}&partition_id={PARTITION_ID}\
                 &kind=offset&value=0&count=1&auto_commit=false"
            )),
            StatusCode::OK,
        ),
        (
            http.client.put(&offsets).json(&store),
            StatusCode::NO_CONTENT,
        ),
        (
            http.client.get(format!(
                "{offsets}?consumer_id={RELAY_CONSUMER_ID}&partition_id={PARTITION_ID}"
            )),
            StatusCode::OK,
        ),
        (
            http.client.delete(format!(
                "{offsets}/{RELAY_CONSUMER_ID}?partition_id={PARTITION_ID}"
            )),
            StatusCode::NO_CONTENT,
        ),
    ];
    let count = requests.len() as u64;
    for (request, expected) in requests {
        let response = request
            .bearer_auth(&http.token)
            .send()
            .await
            .expect("partition request");
        let (status, body) = status_and_body(response).await;
        assert_eq!(status, expected, "partition request: {body}");
    }
    count
}

/// A relayed request carries the partition the contacted node chose and the
/// node's proof of it. A backup refuses a proven relay with `NotPrimary`
/// instead of relaying it again, naming the primary of its view so that a
/// contacted node with an older view reaches it in one more hop. It refuses
/// relay fields without a valid, unexpired proof, answers a malformed proven
/// route as retryable, since it points to a relaying node of another build,
/// and ignores a route without the relay marker.
#[iggy_harness(cluster_nodes = 3, server(
    metadata.journal_slots = "256",
    http.jwt.encoding_secret = "0123456789abcdef0123456789abcdef",
    http.jwt.decoding_secret = "0123456789abcdef0123456789abcdef"
))]
async fn given_split_primaries_when_a_relayed_request_reaches_a_backup_should_refuse_not_primary(
    harness: &mut TestHarness,
) {
    let (partition_primary, backup, partition_view) = seed_split_primaries(harness).await;
    assert_ne!(partition_primary, backup);
    let http = HttpClient::login_root_no_redirect(node_url(harness, backup)).await;
    let send_path = format!("/streams/{STREAM_NAME}/topics/{TOPIC_NAME}/messages");
    let poll_path = format!(
        "{send_path}?consumer_id={RELAY_CONSUMER_ID}&partition_id={PARTITION_ID}\
         &kind=offset&value=0&count=1&auto_commit=false"
    );
    let send = |route: &str| {
        http.client
            .post(http.url(&send_path))
            .bearer_auth(&http.token)
            .header(PARTITION_ROUTE_HEADER, route)
            .json(&send_body(RELAYED_PAYLOADS[0]))
    };
    let relayed_send = |route: &str, proof: String| {
        send(route)
            .header(FORWARDED_HEADER, "1")
            .header(RELAY_PROOF_HEADER, proof)
    };

    for (request, name) in [
        (
            relayed_send(
                ROUTE_AT_FIRST_OP,
                fresh_relay_proof("POST", &send_path, ROUTE_AT_FIRST_OP),
            ),
            "send",
        ),
        (
            http.client
                .get(http.url(&poll_path))
                .bearer_auth(&http.token)
                .header(FORWARDED_HEADER, "1")
                .header(PARTITION_ROUTE_HEADER, ROUTE_AT_FIRST_OP)
                .header(
                    RELAY_PROOF_HEADER,
                    fresh_relay_proof("GET", &poll_path, ROUTE_AT_FIRST_OP),
                ),
            "poll",
        ),
    ] {
        let response = request.send().await.expect("relayed request");
        assert_eq!(
            response.status(),
            StatusCode::SERVICE_UNAVAILABLE,
            "relayed {name} on a backup"
        );
        assert!(response.headers().contains_key(RETRY_AFTER));
        assert_eq!(
            response
                .headers()
                .get(PARTITION_PRIMARY_HEADER)
                .map(|value| value.to_str().expect("an ASCII primary")),
            Some(format!("0,{partition_view},{partition_primary}").as_str()),
            "relayed {name} names the primary of the backup's view"
        );
        let body: serde_json::Value = response.json().await.expect("decode the error body");
        assert_eq!(
            body["id"],
            IggyError::NotPrimary.as_code(),
            "relayed {name}"
        );
    }

    let unreachable_frontier = format!("0,1,0,{},0,5000", u64::MAX);
    let expired = relay_proof(
        "POST",
        &send_path,
        ROUTE_AT_FIRST_OP,
        IggyTimestamp::now().as_micros() - RELAY_PROOF_LIFETIME_MICROS,
    );
    for (request, name) in [
        (
            send(ROUTE_AT_FIRST_OP).header(FORWARDED_HEADER, "1"),
            "no proof",
        ),
        (
            relayed_send(
                &unreachable_frontier,
                fresh_relay_proof("POST", &send_path, ROUTE_AT_FIRST_OP),
            ),
            "a forged frontier",
        ),
        (relayed_send(ROUTE_AT_FIRST_OP, expired), "an expired proof"),
    ] {
        let response = request.send().await.expect("unproven relay");
        assert_eq!(
            response.status(),
            StatusCode::FORBIDDEN,
            "relay with {name}"
        );
    }

    let response = relayed_send("0,1", fresh_relay_proof("POST", &send_path, "0,1"))
        .send()
        .await
        .expect("malformed relayed send");
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(response.headers().contains_key(RETRY_AFTER));
    let body: serde_json::Value = response.json().await.expect("decode the error body");
    assert_eq!(body["id"], IggyError::TransientNotAccepted.as_code());

    let response = send(ROUTE_AT_FIRST_OP)
        .send()
        .await
        .expect("send with a route and no relay marker");
    assert_eq!(response.status(), StatusCode::CREATED);
}

/// A read changes no state, so a backup resends a relayed read whose partition
/// primary died before it answered, and the caller gets the answer of the next
/// primary. A poll with `auto_commit` may have moved its offset, so its outcome
/// stays unknown.
#[iggy_harness(cluster_nodes = 3, server(
    metadata.journal_slots = "256",
    http.jwt.encoding_secret = "0123456789abcdef0123456789abcdef",
    http.jwt.decoding_secret = "0123456789abcdef0123456789abcdef"
))]
async fn given_split_primaries_when_a_relayed_read_loses_its_primary_should_resend_it(
    harness: &mut TestHarness,
) {
    let (partition_primary, backup, _) = seed_split_primaries(harness).await;
    assert_ne!(partition_primary, backup);
    let http = HttpClient::login_root_no_redirect(node_url(harness, backup)).await;
    let offsets = http.url(&format!(
        "/streams/{STREAM_NAME}/topics/{TOPIC_NAME}/consumer-offsets"
    ));
    let store = StoreConsumerOffset {
        context: None,
        consumer: Consumer::new(Identifier::numeric(RELAY_CONSUMER_ID).unwrap()),
        partition_id: Some(PARTITION_ID),
        offset: 1,
    };
    let response = http
        .client
        .put(&offsets)
        .bearer_auth(&http.token)
        .json(&store)
        .send()
        .await
        .expect("store offset request");
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let messages = http.url(&format!(
        "/streams/{STREAM_NAME}/topics/{TOPIC_NAME}/messages"
    ));
    let poll = format!(
        "{messages}?consumer_id={RELAY_CONSUMER_ID}&partition_id={PARTITION_ID}\
         &kind=offset&value=0&count={}&auto_commit=false",
        GROUP_PAYLOADS.len()
    );
    // A poll that stores its offset is a POST, so nothing resends it as a read.
    let committing_poll = format!(
        "{messages}/deferred?consumer_id={RELAY_CONSUMER_ID}&partition_id={PARTITION_ID}\
         &kind=offset&value=0&count={}&auto_commit=true&wait_us=0",
        GROUP_PAYLOADS.len()
    );
    let get = |url: String| http.client.get(url).bearer_auth(&http.token).send();
    let post = |url: String| http.client.post(url).bearer_auth(&http.token).send();

    // A frozen primary takes the relayed requests and never answers them.
    pause_node(harness, partition_primary, true);
    let offset = format!("{offsets}?consumer_id={RELAY_CONSUMER_ID}&partition_id={PARTITION_ID}");
    let (offset_read, read, auto_commit, ()) = tokio::join!(
        get(offset.clone()),
        get(poll.clone()),
        post(committing_poll),
        async {
            wait_for_queued_relays(harness, partition_primary, 3).await;
            harness
                .kill_node(partition_primary)
                .expect("kill the frozen partition primary");
        },
    );

    let response = read.expect("poll without auto_commit");
    let response = if response.status() == StatusCode::SERVICE_UNAVAILABLE {
        until_primary_resolved(|| async { get(poll.clone()).await.expect("read-only poll") }).await
    } else {
        response
    };
    let (status, body) = status_and_body(response).await;
    assert_eq!(status, StatusCode::OK, "poll without auto_commit: {body}");
    let polled: PolledMessages = serde_json::from_str(&body).expect("decode PolledMessages");
    assert_eq!(polled.messages.len(), GROUP_PAYLOADS.len());
    let (status, body) = status_and_body(auto_commit.expect("poll with auto_commit")).await;
    assert_eq!(
        status,
        StatusCode::BAD_GATEWAY,
        "poll with auto_commit: {body}"
    );
    let body: serde_json::Value = serde_json::from_str(&body).expect("decode the error body");
    assert_eq!(body["code"], "forward_failed");
    let (status, body) = status_and_body(offset_read.expect("offset read")).await;
    // A new primary refuses to read a stored offset until it applied its view
    // start. That refusal admits nothing, so the caller resends the read.
    let (status, body) = if status == StatusCode::SERVICE_UNAVAILABLE {
        status_and_body(
            until_primary_resolved(|| async { get(offset.clone()).await.expect("offset read") })
                .await,
        )
        .await
    } else {
        (status, body)
    };
    assert_eq!(status, StatusCode::OK, "offset read: {body}");
    let info: ConsumerOffsetInfo = serde_json::from_str(&body).expect("decode ConsumerOffsetInfo");
    assert_eq!(info.stored_offset, store.offset);
}

/// The stopped HTTP listener cannot consume bytes. Nonempty receive queues
/// prove the relay requests reached it before it is resumed or killed.
async fn wait_for_queued_relays(harness: &TestHarness, node: usize, expected: usize) {
    const TCP_ESTABLISHED: &str = "01";
    let port = harness
        .node(node)
        .http_addr()
        .expect("node HTTP address")
        .port();
    timeout(PRECONDITION_BUDGET, async {
        loop {
            let queued = ["/proc/net/tcp", "/proc/net/tcp6"]
                .into_iter()
                .map(|path| {
                    std::fs::read_to_string(path)
                        .expect("read the kernel TCP connection table")
                        .lines()
                        .skip(1)
                        .filter(|line| {
                            let fields: Vec<_> = line.split_whitespace().collect();
                            fields.get(3) == Some(&TCP_ESTABLISHED)
                                && fields
                                    .get(1)
                                    .and_then(|address| address.rsplit_once(':'))
                                    .and_then(|(_, port)| u16::from_str_radix(port, 16).ok())
                                    == Some(port)
                                && fields
                                    .get(4)
                                    .and_then(|queues| queues.split_once(':'))
                                    .and_then(|(_, received)| {
                                        usize::from_str_radix(received, 16).ok()
                                    })
                                    .is_some_and(|received| received > 0)
                        })
                        .count()
                })
                .sum::<usize>();
            if queued >= expected {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("every HTTP relay must reach the paused partition primary");
}
