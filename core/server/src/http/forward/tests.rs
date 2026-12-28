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

#![expect(
    unused_results,
    clippy::shadow_unrelated,
    reason = "test code discards the results that it does not assert on and reuses names for each step"
)]

use super::*;

use std::io::{Read, Write};
use std::pin::pin;

use configs::cluster::{ClusterNodeConfig, ResolvedClusterNode, TransportPorts};
use futures::channel::oneshot;
use futures::poll;
use hyper::service::Service as _;
use hyper_util::service::TowerToHyperService;
use iggy_binary_protocol::requests::users::UpdatePermissionsRequest;
use iggy_binary_protocol::requests::users::login_register::CredentialProof;
use iggy_binary_protocol::{Operation, WireEncode, WireIdentifier};
use iggy_common::{IggyDuration, ReplicaEndpoint};
use message_bus::transports::tls::install_default_crypto_provider;
use server_common::sharding::{PartitionLocation, ShardId};
use shard::shards_table::ShardsTable;
use shard::{LifecycleFrame, ShardFrame, shard_channel};

use crate::dispatch::test_support::{create_one_partition_in, create_reader_request};
use crate::http::admission::MAX_IN_FLIGHT_RELAY_TARGETS;
use crate::http::handlers::HTTP_UNREGISTERED_CLIENT_ID;
use crate::http::reads::tests::{
    CLUSTER_UID, READER_CREATED_AT, READER_ID, commit_user_request, read_state, read_state_on,
    read_state_with_frontier,
};
use crate::http::router;

#[test]
fn given_relay_timeout_when_request_is_read_only_should_report_retryable_unavailability() {
    let response = forward_timeout(RelayKind::Partition(PartitionEffect::Read));
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(response.headers().contains_key(RETRY_AFTER));
    for kind in [
        RelayKind::Metadata,
        RelayKind::Partition(PartitionEffect::Write),
    ] {
        assert_eq!(forward_timeout(kind).status(), StatusCode::GATEWAY_TIMEOUT);
    }
}

#[test]
fn linearizable_query_detected_only_on_exact_pair() {
    assert!(wants_linearizable(Some("consistency=linearizable")));
    assert!(wants_linearizable(Some("foo=bar&consistency=linearizable")));
    assert!(!wants_linearizable(Some("consistency=serializable")));
    assert!(!wants_linearizable(Some("consistency=LINEARIZABLE")));
    assert!(!wants_linearizable(None));
}

#[test]
fn partition_route_header_round_trips() {
    let route = PartitionRoute {
        partition_id: 3,
        context: PartitionContext {
            incarnation: 7,
            owner_generation: 0,
            metadata_op: 41,
        },
        configuration_epoch: 2,
        budget: Duration::from_millis(9_900),
    };
    assert_eq!(route.to_string(), "3,7,0,41,2,9900");
    assert_eq!(route.to_string().parse::<PartitionRoute>(), Ok(route));
}

#[test]
fn partition_route_header_refuses_malformed_values() {
    for malformed in [
        "",
        "3,7,0,41,9900",
        "3,7,0,41,2,9900,1",
        "3,7,0,41,2,soon",
        "-3,7,0,41,2,9900",
        "3,,0,41,2,9900",
        "4294967296,7,0,41,2,9900",
        "+3,7,0,41,2,9900",
        "3,7,0,+41,2,9900",
        "3,7,0,41,+2,9900",
        "03,7,0,41,2,9900",
        "3,7,0,41,02,9900",
        "3,7,0,41,2,09900",
    ] {
        assert_eq!(
            malformed.parse::<PartitionRoute>(),
            Err(IggyError::InvalidCommand),
            "{malformed:?} must be refused"
        );
    }
}

const KEY_MATERIAL: &str = "0123456789abcdef0123456789abcdef";
const SEND_PATH: &str = "/streams/1/topics/1/messages";

fn received(method: Method, path_and_query: &str, headers: HeaderMap) -> Request {
    let mut request = Request::builder()
        .method(method)
        .uri(path_and_query)
        .body(Body::empty())
        .expect("a valid request");
    *request.headers_mut() = headers;
    request
}

fn marked(route: &HeaderValue, proof: Option<&HeaderValue>) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(FORWARDED_HEADER, FORWARDED_VALUE);
    headers.insert(PARTITION_ROUTE_HEADER, route.clone());
    if let Some(proof) = proof {
        headers.insert(RELAY_PROOF_HEADER, proof.clone());
    }
    headers
}

fn send_proof(key: &RelayKey, route: &HeaderValue, made_at: IggyTimestamp) -> HeaderValue {
    key.prove(&Method::POST, SEND_PATH, route, made_at)
        .expect("a proof is a valid header value")
}

#[compio::test]
async fn given_expired_metadata_when_contacted_or_relayed_partition_requests_arrive_should_refuse_before_namespace_and_grants()
 {
    const SEND_BODY: &str =
        r#"{"partitioning":{"kind":"balanced","value":""},"messages":[{"id":1,"payload":"eA=="}]}"#;
    const STORE_BODY: &str = r#"{"consumer_id":1,"partition_id":0,"offset":0}"#;
    let epoch = Instant::now().checked_sub(Duration::from_secs(9)).unwrap();
    let frontier = Arc::new(
        metadata::AppliedFrontier::default()
            .with_partition_freshness(epoch, Duration::from_secs(5)),
    );
    frontier.credit_partition_freshness(epoch, Duration::ZERO);
    let (sender, inbox, _replies) = shard_channel(0, 1, 1);
    let state = read_state_with_frontier(Some(sender), Some(KEY_MATERIAL), frontier);
    let namespace = create_one_partition_in(&state.shard.plane.metadata().mux_stm);
    commit_user_request(
        &state,
        READER_CREATED_AT,
        Operation::CreateUser,
        &create_reader_request().to_bytes(),
    );
    let revoke = UpdatePermissionsRequest {
        user_id: WireIdentifier::numeric(READER_ID),
        permissions: None,
    };
    commit_user_request(
        &state,
        READER_CREATED_AT + 1,
        Operation::UpdatePermissions,
        &revoke.to_bytes(),
    );
    let token = state
        .jwt
        .generate(
            READER_ID,
            CredentialProof::account(READER_CREATED_AT, READER_CREATED_AT),
            CLUSTER_UID,
            u64::MAX,
        )
        .unwrap();
    let route = HeaderValue::try_from(
        PartitionRoute {
            partition_id: 0,
            context: PartitionContext {
                incarnation: state
                    .shard
                    .plane
                    .metadata()
                    .mux_stm
                    .streams()
                    .created_revision_for_namespace(namespace)
                    .unwrap(),
                owner_generation: 0,
                metadata_op: 0,
            },
            configuration_epoch: 0,
            budget: PARTITION_REQUEST_DEADLINE,
        }
        .to_string(),
    )
    .unwrap();
    let service = TowerToHyperService::new(router(
        state.clone(),
        state.forward.body_limit,
        None,
        None,
        false,
    ));
    for relayed in [false, true] {
        for stream in ["stream", "missing"] {
            for (method, suffix, body) in [
                (
                    Method::GET,
                    "messages?consumer_id=1&partition_id=0&kind=offset&value=0&count=1",
                    "",
                ),
                (
                    Method::GET,
                    "consumer-offsets?consumer_id=1&partition_id=0",
                    "",
                ),
                (Method::POST, "messages", SEND_BODY),
                (Method::PUT, "consumer-offsets", STORE_BODY),
                (Method::DELETE, "consumer-offsets/1?partition_id=0", ""),
            ] {
                let path = format!("/streams/{stream}/topics/topic/{suffix}");
                let mut headers = if relayed {
                    let proof = RelayKey::derive(KEY_MATERIAL)
                        .prove(&method, &path, &route, IggyTimestamp::now())
                        .unwrap();
                    marked(&route, Some(&proof))
                } else {
                    HeaderMap::new()
                };
                headers.insert(
                    AUTHORIZATION,
                    HeaderValue::try_from(format!("Bearer {}", token.access_token)).unwrap(),
                );
                headers.insert(
                    axum::http::header::CONTENT_TYPE,
                    HeaderValue::from_static("application/json"),
                );
                let mut request = received(method.clone(), &path, headers);
                *request.body_mut() = Body::from(body);
                let response = service.call(request).await.unwrap();
                assert_eq!(
                    response.status(),
                    StatusCode::SERVICE_UNAVAILABLE,
                    "{method} {path}, relayed={relayed}"
                );
                let body = axum::body::to_bytes(response.into_body(), usize::MAX)
                    .await
                    .unwrap();
                let error: serde_json::Value = serde_json::from_slice(&body).unwrap();
                assert_eq!(
                    error["code"], "transient_not_accepted",
                    "{method} {path}: {error}"
                );
                assert!(
                    inbox.try_recv().is_err(),
                    "expired request must not reach a partition"
                );
            }
        }
    }
}

#[test]
fn only_a_marked_and_proven_request_reads_its_partition_route() {
    let key = RelayKey::derive(KEY_MATERIAL);
    let now = IggyTimestamp::now();
    let hop = |headers: &HeaderMap| {
        partition_hop(
            &received(Method::POST, SEND_PATH, headers.clone()),
            Some(&key),
            now,
        )
    };
    let route = HeaderValue::from_static("3,7,0,41,0,9900");
    let mut headers = marked(&route, Some(&send_proof(&key, &route, now)));
    headers.remove(FORWARDED_HEADER);
    assert_eq!(hop(&headers), Ok(PartitionHop::Contacted));

    headers.insert(FORWARDED_HEADER, FORWARDED_VALUE);
    let Ok(PartitionHop::Target(parsed)) = hop(&headers) else {
        panic!("a marked request must carry its route")
    };
    assert_eq!(parsed.partition_id, 3);
    assert_eq!(parsed.context.metadata_op, 41);

    headers.remove(PARTITION_ROUTE_HEADER);
    assert_eq!(hop(&headers), Ok(PartitionHop::Unrouted));

    let malformed = HeaderValue::from_static("3,7");
    let headers = marked(&malformed, Some(&send_proof(&key, &malformed, now)));
    assert_eq!(hop(&headers), Err(HopRefusal::MalformedRoute));
}

#[tokio::test]
async fn a_malformed_route_under_a_valid_proof_answers_the_relaying_node_as_retryable() {
    let response = HopRefusal::MalformedRoute.into_response();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let error: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(error["code"], "transient_not_accepted", "{error}");
}

/// A build without the configuration epoch writes a five-field route and
/// signs it under the same key and signed bytes as this build, so its proof
/// verifies here.
#[compio::test]
async fn given_a_five_field_route_of_another_build_when_relayed_to_this_hop_target_should_answer_retryable()
 {
    const OTHER_BUILD_ROUTE: &str = "1,2,0,7,9899";
    let state = read_state_on(None, Some(KEY_MATERIAL));
    let route = HeaderValue::from_static(OTHER_BUILD_ROUTE);
    let proof = send_proof(
        &RelayKey::derive(KEY_MATERIAL),
        &route,
        IggyTimestamp::now(),
    );
    let mut headers = marked(&route, Some(&proof));
    headers.insert(
        axum::http::header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    let mut request = received(Method::POST, SEND_PATH, headers);
    *request.body_mut() = Body::from(
        r#"{"partitioning":{"kind":"partition_id","value":"AQAAAA=="},"messages":[{"id":1,"payload":"eA=="}]}"#,
    );
    let service = TowerToHyperService::new(router(
        state.clone(),
        state.forward.body_limit,
        None,
        None,
        false,
    ));
    let response = service.call(request).await.expect("the hop target answers");
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(!response.headers().contains_key(RELAY_REFUSAL_HEADER));
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let error: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(error["code"], "transient_not_accepted", "{error}");
}

#[test]
fn given_relay_fields_without_a_valid_proof_when_reading_the_hop_should_refuse_them() {
    let key = RelayKey::derive(KEY_MATERIAL);
    let now = IggyTimestamp::now();
    let later = now + IggyDuration::from(RELAY_PROOF_LIFETIME + Duration::from_secs(1));
    let genuine = HeaderValue::from_static("3,7,0,41,0,9900");
    let unreachable_frontier = HeaderValue::from_static("3,7,0,18446744073709551615,0,9900");
    let proof = send_proof(&key, &genuine, now);
    let early = send_proof(&key, &genuine, later);
    for (case, method, headers, relay_key, at, refusal) in [
        (
            "no proof",
            Method::POST,
            marked(&genuine, None),
            Some(&key),
            now,
            UnprovenRelay::Invalid,
        ),
        (
            "forged frontier",
            Method::POST,
            marked(&unreachable_frontier, Some(&proof)),
            Some(&key),
            now,
            UnprovenRelay::Invalid,
        ),
        (
            "another method",
            Method::GET,
            marked(&genuine, Some(&proof)),
            Some(&key),
            now,
            UnprovenRelay::Invalid,
        ),
        (
            "expired proof",
            Method::POST,
            marked(&genuine, Some(&proof)),
            Some(&key),
            later,
            UnprovenRelay::Expired(Duration::from_secs(1)),
        ),
        (
            "proof made ahead of this node's clock",
            Method::POST,
            marked(&genuine, Some(&early)),
            Some(&key),
            now,
            UnprovenRelay::Early(RELAY_PROOF_LIFETIME + Duration::from_secs(1)),
        ),
        (
            "no cluster key material",
            Method::POST,
            marked(&genuine, Some(&proof)),
            None,
            now,
            UnprovenRelay::Invalid,
        ),
    ] {
        assert_eq!(
            partition_hop(&received(method, SEND_PATH, headers), relay_key, at),
            Err(HopRefusal::Unproven(refusal)),
            "{case}"
        );
    }
}

#[test]
fn given_relay_headers_of_an_attempt_when_the_hop_target_reads_them_should_prove_the_route() {
    let key = RelayKey::derive(KEY_MATERIAL);
    let request = PartitionRequest {
        method: Method::GET,
        headers: forwarded_headers(&HeaderMap::new()),
        path_and_query: format!("{SEND_PATH}?consumer_id=o'brien"),
        body: Bytes::new(),
        deferred: false,
        hop: PartitionHop::Contacted,
        deadline: Instant::now(),
    };
    let route = PartitionRoute {
        partition_id: 3,
        context: PartitionContext {
            incarnation: 7,
            owner_generation: 0,
            metadata_op: 41,
        },
        configuration_epoch: 0,
        budget: Duration::from_millis(9_900),
    };
    let url = format!("http://127.0.0.1:3000{}", request.path_and_query);
    let headers = relay_headers(&key, &request, route, &url).expect("relay headers");
    // The URL percent-encodes the quote the caller sent raw, and the hop
    // target receives the encoded form.
    let target = received(
        Method::GET,
        &format!("{SEND_PATH}?consumer_id=o%27brien"),
        headers.clone(),
    );
    assert_eq!(
        partition_hop(&target, Some(&key), IggyTimestamp::now()),
        Ok(PartitionHop::Target(route))
    );
    let moved = received(
        Method::GET,
        &format!("{SEND_PATH}?consumer_id=other"),
        headers,
    );
    assert_eq!(
        partition_hop(&moved, Some(&key), IggyTimestamp::now()),
        Err(HopRefusal::Unproven(UnprovenRelay::Invalid))
    );
}

#[compio::test]
async fn given_relay_fields_without_a_valid_proof_when_answering_should_name_the_refusal() {
    let state = read_state_on(None, Some(KEY_MATERIAL));
    let service = TowerToHyperService::new(router(
        state.clone(),
        state.forward.body_limit,
        None,
        None,
        false,
    ));
    let route = HeaderValue::from_static("3,7,0,41,0,9900");
    for request in [
        received(Method::POST, SEND_PATH, marked(&route, None)),
        received(Method::GET, METADATA_FLOOR_PATH, HeaderMap::new()),
    ] {
        let path = request.uri().path().to_owned();
        let response = service.call(request).await.expect("the node answers");
        assert_eq!(response.status(), StatusCode::FORBIDDEN, "{path}");
        assert_eq!(
            response.headers().get(RELAY_REFUSAL_HEADER),
            Some(&HeaderValue::from_static(UnprovenRelay::Invalid.as_str())),
            "{path}"
        );
    }
}

#[compio::test]
async fn given_expired_partition_admission_when_answering_the_metadata_floor_should_refuse() {
    let epoch = Instant::now().checked_sub(Duration::from_secs(9)).unwrap();
    for (credited_at, expected) in [
        (Instant::now(), StatusCode::NO_CONTENT),
        (epoch, StatusCode::SERVICE_UNAVAILABLE),
    ] {
        let frontier = Arc::new(
            metadata::AppliedFrontier::default()
                .with_partition_freshness(epoch, Duration::from_secs(5)),
        );
        frontier.credit_partition_freshness(credited_at, Duration::ZERO);
        let state = read_state_with_frontier(None, Some(KEY_MATERIAL), frontier);
        let proof = RelayKey::derive(KEY_MATERIAL)
            .prove(
                &Method::GET,
                METADATA_FLOOR_PATH,
                &NO_PARTITION_ROUTE,
                IggyTimestamp::now(),
            )
            .expect("a proof is a valid header value");
        let mut headers = HeaderMap::new();
        headers.insert(RELAY_PROOF_HEADER, proof);

        let response = answer_metadata_floor(
            State(state),
            received(Method::GET, METADATA_FLOOR_PATH, headers),
        )
        .await;

        assert_eq!(response.status(), expected);
    }
}

#[compio::test]
async fn given_a_refusal_of_this_nodes_relay_proof_when_classifying_should_answer_it_as_no_403() {
    install_default_crypto_provider();
    let forward =
        build_forward_state(&HttpTlsConfig::default(), 1024, None).expect("forward client");
    let (address, server) = answer_with(vec![
        refused_proof_reply(UnprovenRelay::Expired(Duration::from_secs(1))),
        plain_reply(StatusCode::FORBIDDEN),
    ]);
    let mut answers = Vec::new();
    for _ in 0..2 {
        let response = forward
            .client
            .get(format!("http://{address}/consumer-offsets"))
            .expect("offset request")
            .send()
            .await
            .expect("the target answers");
        let AttemptOutcome::Relay(answer) =
            classify_forwarded_reply(response, RelayKind::Partition(PartitionEffect::Read)).await
        else {
            panic!("a 403 is never retried")
        };
        let status = answer.status();
        let body = to_bytes(answer.into_body(), usize::MAX)
            .await
            .expect("answer body");
        let code = serde_json::from_slice::<serde_json::Value>(&body)
            .ok()
            .and_then(|error| error["code"].as_str().map(str::to_owned));
        answers.push((status, code));
    }
    assert_eq!(
        answers,
        [
            (
                StatusCode::SERVICE_UNAVAILABLE,
                Some("relay_refused".to_owned())
            ),
            (StatusCode::FORBIDDEN, None),
        ]
    );
    server.join().expect("HTTP server finished");
}

/// The primary already acknowledged a successful partition reply, and a
/// committing poll may already have stored its offset, so its size is not
/// refused: a reply that declares more than the body bound still streams,
/// whatever the method. A metadata reply of that size is still refused.
#[compio::test]
async fn given_a_successful_partition_reply_above_the_body_bound_when_classifying_should_stream_it()
{
    install_default_crypto_provider();
    let forward =
        build_forward_state(&HttpTlsConfig::default(), 1024, None).expect("forward client");
    let oversized = format!(
        "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
        RESPONSE_BODY_LIMIT + 1
    );
    let (address, server) = answer_with(vec![oversized.clone(), oversized]);
    let mut statuses = Vec::new();
    for kind in [
        RelayKind::Partition(PartitionEffect::Write),
        RelayKind::Metadata,
    ] {
        let response = forward
            .client
            .post(format!("http://{address}/messages/deferred"))
            .expect("poll request")
            .send()
            .await
            .expect("the target answers");
        let AttemptOutcome::Relay(answer) = classify_forwarded_reply(response, kind).await else {
            panic!("a 200 is never retried")
        };
        statuses.push(answer.status());
    }
    assert_eq!(statuses, [StatusCode::OK, StatusCode::BAD_GATEWAY]);
    server.join().expect("HTTP server finished");
}

#[compio::test]
async fn given_a_refusal_of_this_nodes_proof_when_reading_the_metadata_floor_should_stop() {
    const FLOOR: u64 = 41;
    let (address, server) = answer_with(vec![
        refused_proof_reply(UnprovenRelay::Invalid),
        plain_reply(StatusCode::SERVICE_UNAVAILABLE),
        format!(
            "HTTP/1.1 204 No Content\r\n{APPLIED_OP_HEADER}: {FLOOR}\r\nconnection: close\r\n\r\n"
        ),
    ]);
    let state = state_with_metadata_primary_at(address, None);
    let relay_key = state.forward.relay_key.as_ref().expect("a relay key");
    let peer = state.node_http_authority(0).unwrap();
    for read in [
        ControlFlow::Break(None),
        ControlFlow::Continue(()),
        ControlFlow::Break(Some(FLOOR)),
    ] {
        assert_eq!(read_metadata_floor(&state, relay_key, &peer).await, read);
    }
    server.join().expect("HTTP server finished");
}

#[compio::test]
async fn given_a_rejected_proof_when_awaiting_the_metadata_floor_should_report_relay_refused() {
    let (address, server) = answer_with(vec![refused_proof_reply(UnprovenRelay::Invalid)]);
    let state = state_with_metadata_primary_at(address, None);
    let refusal = crate::http::reads::await_metadata_floor(
        &state,
        Instant::now() + PARTITION_REQUEST_DEADLINE,
    )
    .await
    .expect_err("a refused proof must stop the read");
    assert!(matches!(refusal, ReadError::RelayRefused));
    let response = refusal.into_response();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["code"], "relay_refused");
    assert_eq!(state.forward.in_flight.get(), 0);
    server.join().unwrap();
}

#[compio::test]
async fn given_noncanonical_applied_op_when_reading_metadata_floor_should_retry() {
    let floors = ["+41", "041", "41"];
    let (address, server) = answer_with(floors.iter().map(|floor| format!(
        "HTTP/1.1 204 No Content\r\n{APPLIED_OP_HEADER}: {floor}\r\nconnection: close\r\n\r\n"
    )).collect());
    let mut outcomes = Vec::new();
    let state = state_with_metadata_primary_at(address, None);
    let relay_key = state.forward.relay_key.as_ref().unwrap();
    let peer = state.node_http_authority(0).unwrap();
    for _ in floors {
        outcomes.push(read_metadata_floor(&state, relay_key, &peer).await);
    }
    server.join().unwrap();
    assert_eq!(
        outcomes,
        [
            ControlFlow::Continue(()),
            ControlFlow::Continue(()),
            ControlFlow::Break(Some(41))
        ]
    );
}

#[test]
fn given_noncanonical_applied_op_when_recording_relay_should_preserve_floor() {
    let state = read_state_on(None, Some(KEY_MATERIAL));
    for value in ["+41", "041", "41"] {
        let response = (StatusCode::NO_CONTENT, [(APPLIED_OP_HEADER, value)]).into_response();
        record_relayed_floor(&state, READER_ID, &response);
        assert_eq!(
            state.metadata_watermarks.get(READER_ID),
            if value == "41" { 41 } else { 0 }
        );
    }
}

/// Answer each of `replies` on a connection of its own once that
/// connection's request head arrived, as a node that answers exactly so.
fn answer_with(replies: Vec<String>) -> (SocketAddr, std::thread::JoinHandle<()>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("HTTP listener");
    let address = listener.local_addr().expect("listener address");
    let server = std::thread::spawn(move || {
        for reply in replies {
            let (mut socket, _) = listener.accept().expect("client connection");
            drop(read_request_head(&mut socket));
            socket.write_all(reply.as_bytes()).expect("reply");
        }
    });
    (address, server)
}

fn read_request_head(socket: &mut std::net::TcpStream) -> String {
    const READ_TIMEOUT: Duration = Duration::from_secs(10);
    socket
        .set_read_timeout(Some(READ_TIMEOUT))
        .expect("read timeout");
    let mut request = Vec::new();
    let mut bytes = [0; 1024];
    while !request.windows(4).any(|window| window == b"\r\n\r\n") {
        let read = socket.read(&mut bytes).expect("request bytes");
        assert_ne!(read, 0);
        request.extend_from_slice(&bytes[..read]);
    }
    String::from_utf8(request).expect("ASCII HTTP request")
}

/// A state whose metadata primary, replica 0, serves HTTP at `address`.
fn state_with_metadata_primary_at(address: SocketAddr, hostname: Option<&str>) -> HttpState {
    state_with_node_at(0, address, hostname)
}

/// A state of replica 0 whose roster names node `replica_id` at `address`.
fn state_with_node_at(replica_id: u8, address: SocketAddr, hostname: Option<&str>) -> HttpState {
    let mut state = read_state_on(None, Some(KEY_MATERIAL));
    let roster = Rc::get_mut(&mut Rc::get_mut(&mut state).expect("one state owner").roster)
        .expect("one roster owner");
    roster.enabled = true;
    roster.nodes.push(
        ResolvedClusterNode::try_from(ClusterNodeConfig {
            rack: None,
            name: format!("node-{replica_id}"),
            ip: hostname.is_none().then(|| address.ip().to_string()),
            hostname: hostname.map(str::to_owned),
            advertised_address: None,
            advertised_addresses: Vec::new(),
            replica_id,
            ports: TransportPorts {
                http: Some(address.port()),
                ..TransportPorts::default()
            },
        })
        .expect("a valid roster node"),
    );
    state
}

fn floor_reply(floor: u64) -> String {
    format!("HTTP/1.1 204 No Content\r\n{APPLIED_OP_HEADER}: {floor}\r\nconnection: close\r\n\r\n")
}

fn refused_proof_reply(unproven: UnprovenRelay) -> String {
    format!(
        "HTTP/1.1 403 Forbidden\r\n{RELAY_REFUSAL_HEADER}: {}\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
        unproven.as_str()
    )
}

fn plain_reply(status: StatusCode) -> String {
    format!("HTTP/1.1 {status}\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
}

/// A contacted node relays with the metadata op it chose the partition
/// at, and the account of the caller can be as new as that op. The hop
/// target holds the relay until it applied the op and only then checks the
/// bearer and the grants, so it serves an account it did not know yet when
/// the relay arrived.
#[compio::test]
async fn given_a_relay_from_an_account_its_op_created_when_the_hop_target_lags_should_serve_it_once_applied()
 {
    const POLL_PATH: &str = "/streams/stream/topics/topic/messages?consumer_id=1&partition_id=0&kind=offset&value=0&count=1";
    let (sender, shard_inbox, _shard_replies) = shard_channel(0, 1, 1);
    let state = read_state_on(Some(sender), Some(KEY_MATERIAL));
    let metadata = state.shard.plane.metadata();
    let namespace = create_one_partition_in(&metadata.mux_stm);
    state
        .shard
        .shards_table()
        .insert(namespace, PartitionLocation::new(ShardId::new(0), 0));
    let frontier = metadata.applied_frontier();
    assert!(
        frontier.get() < READER_CREATED_AT,
        "the hop target has not applied the op that creates the reader"
    );
    let route = PartitionRoute {
        partition_id: 0,
        context: metadata
            .mux_stm
            .streams()
            .poll_metadata(namespace, None, HTTP_UNREGISTERED_CLIENT_ID)
            .expect("the partition resolves")
            .context(READER_CREATED_AT),
        configuration_epoch: 0,
        budget: PARTITION_REQUEST_DEADLINE,
    };
    let route = HeaderValue::try_from(route.to_string()).expect("a route is a header value");
    let proof = RelayKey::derive(KEY_MATERIAL)
        .prove(&Method::GET, POLL_PATH, &route, IggyTimestamp::now())
        .expect("a proof is a header value");
    let token = state
        .jwt
        .generate(
            READER_ID,
            CredentialProof::account(READER_CREATED_AT, READER_CREATED_AT),
            CLUSTER_UID,
            u64::MAX,
        )
        .expect("a token for the reader");
    let mut headers = marked(&route, Some(&proof));
    headers.insert(
        AUTHORIZATION,
        HeaderValue::try_from(format!("Bearer {}", token.access_token))
            .expect("a bearer is a header value"),
    );
    let service = TowerToHyperService::new(router(
        state.clone(),
        state.forward.body_limit,
        None,
        None,
        false,
    ));
    let mut response = pin!(service.call(received(Method::GET, POLL_PATH, headers)));
    assert!(
        poll!(response.as_mut()).is_pending(),
        "the hop target must hold the relay for its op"
    );

    commit_user_request(
        &state,
        READER_CREATED_AT,
        Operation::CreateUser,
        &create_reader_request().to_bytes(),
    );
    frontier.advance(READER_CREATED_AT);
    assert!(
        poll!(response.as_mut()).is_pending(),
        "the poll waits for its partition"
    );
    let Ok(ShardFrame::Lifecycle(LifecycleFrame::PartitionRead {
        read: shard::PartitionRead::UnboundPollOnPrimary { metadata, .. },
        reply,
        ..
    })) = shard_inbox.try_recv()
    else {
        panic!("the hop target must serve the relay once it applied its op");
    };
    reply
        .try_send(PartitionReadReply::Poll {
            context: metadata.context(READER_CREATED_AT),
            empty_permit: None,
            fragments: Vec::new().into(),
            current_offset: 0,
            encryptor: None,
            next_offset: None,
        })
        .expect("the poll waits for its reply");
    assert_eq!(
        response.await.expect("the hop target answers").status(),
        StatusCode::OK
    );
}

#[compio::test]
async fn given_full_relay_slots_when_a_deferred_poll_is_relayed_should_refuse_with_the_deferred_capacity_code()
 {
    const DEFERRED_POLL_PATH: &str = "/streams/stream/topics/topic/messages/deferred?consumer_id=1&partition_id=0&kind=offset&value=0&count=1";
    let capacity = IggyError::DeferredPollCapacityExceeded;
    for (refusal, status) in [
        (
            RelayTargetRefusal::CredentialSaturated,
            StatusCode::TOO_MANY_REQUESTS,
        ),
        (
            RelayTargetRefusal::BudgetSaturated,
            StatusCode::SERVICE_UNAVAILABLE,
        ),
    ] {
        let (answered, retry_after, body) = refused_relayed_poll(DEFERRED_POLL_PATH, refusal).await;
        assert_eq!((answered, retry_after), (status, true), "{refusal:?}");
        // The Rust client reads the id and the Java client the code.
        assert_eq!(body["id"], capacity.as_code(), "{refusal:?}");
        assert_eq!(body["code"], capacity.as_string(), "{refusal:?}");
    }
}

#[compio::test]
async fn given_full_relay_slots_when_an_immediate_poll_is_relayed_should_keep_the_relay_refusal() {
    const POLL_PATH: &str = "/streams/stream/topics/topic/messages?consumer_id=1&partition_id=0&kind=offset&value=0&count=1";
    for (refusal, status, code) in [
        (
            RelayTargetRefusal::CredentialSaturated,
            StatusCode::TOO_MANY_REQUESTS,
            "too_many_relayed_requests",
        ),
        (
            RelayTargetRefusal::BudgetSaturated,
            StatusCode::SERVICE_UNAVAILABLE,
            "relay_target_busy",
        ),
    ] {
        let (answered, retry_after, body) = refused_relayed_poll(POLL_PATH, refusal).await;
        assert_eq!((answered, retry_after), (status, true), "{refusal:?}");
        assert_eq!(body["id"], status.as_u16(), "{refusal:?}");
        assert_eq!(body["code"], code, "{refusal:?}");
    }
}

/// Relays a poll at `path` to a hop target whose relay slots are full in the
/// way `refusal` names: the share of the caller's credential, or every slot
/// of the node. Returns the status, whether `Retry-After` rides along, and
/// the body.
async fn refused_relayed_poll(
    path: &str,
    refusal: RelayTargetRefusal,
) -> (StatusCode, bool, serde_json::Value) {
    let (sender, shard_inbox, _shard_replies) = shard_channel(0, 1, 1);
    let state = read_state_on(Some(sender), Some(KEY_MATERIAL));
    let metadata = state.shard.plane.metadata();
    let namespace = create_one_partition_in(&metadata.mux_stm);
    state
        .shard
        .shards_table()
        .insert(namespace, PartitionLocation::new(ShardId::new(0), 0));
    commit_user_request(
        &state,
        READER_CREATED_AT,
        Operation::CreateUser,
        &create_reader_request().to_bytes(),
    );
    metadata.applied_frontier().advance(READER_CREATED_AT);
    let route = PartitionRoute {
        partition_id: 0,
        context: metadata
            .mux_stm
            .streams()
            .poll_metadata(namespace, None, HTTP_UNREGISTERED_CLIENT_ID)
            .expect("the partition resolves")
            .context(READER_CREATED_AT),
        configuration_epoch: 0,
        budget: PARTITION_REQUEST_DEADLINE,
    };
    let route = HeaderValue::try_from(route.to_string()).expect("a route is a header value");
    let proof = RelayKey::derive(KEY_MATERIAL)
        .prove(&Method::GET, path, &route, IggyTimestamp::now())
        .expect("a proof is a header value");
    let bearer = state
        .jwt
        .generate(
            READER_ID,
            CredentialProof::account(READER_CREATED_AT, READER_CREATED_AT),
            CLUSTER_UID,
            u64::MAX,
        )
        .expect("a token for the reader")
        .access_token;
    let mut headers = marked(&route, Some(&proof));
    headers.insert(
        AUTHORIZATION,
        HeaderValue::try_from(format!("Bearer {bearer}")).expect("a bearer is a header value"),
    );
    let credential = match refusal {
        RelayTargetRefusal::CredentialSaturated => {
            let Ok(verified) = resolve_credential(&state, &bearer).await else {
                panic!("the bearer of the reader verifies");
            };
            Some(credential_key(
                &bearer,
                verified.jwt_id.as_deref(),
                verified.user_id,
                &verified.credential,
            ))
        }
        RelayTargetRefusal::BudgetSaturated => None,
    };
    let targets = if path.contains("/messages/deferred") {
        &state.forward.deferred_relay_targets
    } else {
        &state.forward.relay_targets
    };
    let mut held = Vec::new();
    let full = (0..=MAX_IN_FLIGHT_RELAY_TARGETS).find_map(|other| {
        let key = credential
            .clone()
            .unwrap_or_else(|| format!("other-credential-{other}"));
        targets.admit(key).map(|slot| held.push(slot)).err()
    });
    assert_eq!(full, Some(refusal), "the slots fill as the case names");
    let service = TowerToHyperService::new(router(
        state.clone(),
        state.forward.body_limit,
        None,
        None,
        false,
    ));
    let response = service
        .call(received(Method::GET, path, headers))
        .await
        .expect("the hop target answers");
    drop(held);
    assert!(
        shard_inbox.try_recv().is_err(),
        "a refused relay reaches no shard"
    );
    let status = response.status();
    let retry_after = response.headers().contains_key(RETRY_AFTER);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("the refusal body");
    let body = serde_json::from_slice(&body).expect("an error body");
    (status, retry_after, body)
}

#[test]
fn each_relay_kind_retries_only_its_proof_of_non_admission() {
    fn reply(status: StatusCode, code: Option<u32>, kind: RelayKind) -> bool {
        let body = code.map_or_else(Bytes::new, |code| {
            Bytes::from(format!(
                r#"{{"id":{code},"code":"x","reason":"x","field":null}}"#
            ))
        });
        matches!(
            classify_reply(status, Vec::new(), body, kind, None),
            AttemptOutcome::Retry(None)
        )
    }
    let unavailable = StatusCode::SERVICE_UNAVAILABLE;
    let redirect = StatusCode::TEMPORARY_REDIRECT;
    let not_primary = Some(IggyError::NotPrimary.as_code());
    let not_accepted = Some(IggyError::TransientNotAccepted.as_code());
    let not_committed = Some(IggyError::TransientNotCommitted.as_code());

    for effect in [PartitionEffect::Read, PartitionEffect::Write] {
        let kind = RelayKind::Partition(effect);
        assert!(reply(unavailable, not_primary, kind));
        assert!(!reply(unavailable, not_accepted, kind));
        assert!(!reply(unavailable, not_committed, kind));
        assert!(!reply(redirect, None, kind));
        assert!(!reply(StatusCode::OK, None, kind));
    }

    assert!(reply(unavailable, not_accepted, RelayKind::Metadata));
    assert!(reply(unavailable, not_primary, RelayKind::Metadata));
    assert!(reply(redirect, None, RelayKind::Metadata));
    assert!(!reply(unavailable, not_committed, RelayKind::Metadata));
    assert!(!reply(unavailable, None, RelayKind::Metadata));
}

#[compio::test]
async fn only_a_partition_read_retries_a_failure_after_its_send() {
    install_default_crypto_provider();
    let forward =
        build_forward_state(&HttpTlsConfig::default(), 1024, None).expect("forward client");
    let kinds = [
        (RelayKind::Partition(PartitionEffect::Read), true),
        (RelayKind::Partition(PartitionEffect::Write), false),
        (RelayKind::Metadata, false),
    ];
    let connections = kinds.len();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("HTTP listener");
    let address = listener.local_addr().expect("listener address");
    // Each connection closes once its request arrived, as a primary that
    // dies under a relayed request does.
    let server = std::thread::spawn(move || {
        for _ in 0..connections {
            let (mut socket, _) = listener.accept().expect("client connection");
            drop(read_request_head(&mut socket));
        }
    });
    for (kind, retries) in kinds {
        let error = forward
            .client
            .get(format!("http://{address}/consumer-offsets"))
            .expect("offset request")
            .send()
            .await
            .expect_err("the target closed without a reply");
        assert_eq!(
            matches!(
                classify_transport_error(&error, kind),
                AttemptOutcome::Retry(None)
            ),
            retries,
            "{kind:?} after {error}"
        );
    }
    server.join().expect("HTTP server finished");
}

#[test]
fn forward_guard_caps_and_releases() {
    let in_flight = Rc::new(Cell::new(0));
    let guards: Vec<_> = (0..MAX_IN_FLIGHT_FORWARDS)
        .map(|_| ForwardGuard::admit(&in_flight).expect("under cap"))
        .collect();
    assert!(ForwardGuard::admit(&in_flight).is_none());
    drop(guards);
    assert_eq!(in_flight.get(), 0);
    assert!(ForwardGuard::admit(&in_flight).is_some());
}

/// A waiter whose deadline drops the read it sent must not strand the
/// waiters behind it: the next one sends its own read.
#[compio::test]
async fn given_a_dropped_floor_read_when_waiters_remain_should_send_the_next_read() {
    const FLOOR: u64 = 7;
    let reads = FloorReads::default();
    let mut dropped = Box::pin(reads.read(std::future::pending));
    assert!(poll!(dropped.as_mut()).is_pending());
    let mut waiting = Box::pin(reads.read(|| async { ControlFlow::Break(Some(FLOOR)) }));
    assert!(poll!(waiting.as_mut()).is_pending());
    drop(dropped);
    assert_eq!(waiting.await, ControlFlow::Break(Some(FLOOR)));
}

/// Floor reads have their own budget, so relays that hold every forward
/// slot do not refuse a linearizable read its floor.
#[compio::test]
async fn given_a_full_forward_budget_when_reading_the_metadata_floor_should_still_wait_for_it() {
    let state = read_state_on(None, Some(KEY_MATERIAL));
    state.forward.in_flight.set(MAX_IN_FLIGHT_FORWARDS);
    let mut waiting = Box::pin(metadata_floor(
        &state,
        Instant::now() + PARTITION_REQUEST_DEADLINE,
    ));
    assert!(
        poll!(waiting.as_mut()).is_pending(),
        "a floor read must not take a forward slot"
    );
    assert_eq!(state.forward.in_flight.get(), MAX_IN_FLIGHT_FORWARDS);
}

/// A floor read already sent may miss ops acknowledged after it left, so
/// it serves only the waiter that sent it. The two waiters that arrive
/// while it is in flight share the next read, and the metadata primary
/// answers two reads for three waiters.
#[compio::test]
async fn given_concurrent_floor_waiters_when_a_read_is_in_flight_should_share_the_next_read() {
    const FIRST_FLOOR: u64 = 41;
    const NEXT_FLOOR: u64 = 42;
    let (address, server) = answer_with(vec![floor_reply(FIRST_FLOOR), floor_reply(NEXT_FLOOR)]);
    let state = state_with_metadata_primary_at(address, None);
    let deadline = Instant::now() + Duration::from_secs(2);
    let floors = futures::join!(
        metadata_floor(&state, deadline),
        metadata_floor(&state, deadline),
        metadata_floor(&state, deadline),
    );
    server.join().expect("HTTP server finished");
    assert_eq!(
        [floors.0.ok(), floors.1.ok(), floors.2.ok()],
        [Some(FIRST_FLOOR), Some(NEXT_FLOOR), Some(NEXT_FLOOR)]
    );
}

#[compio::test]
async fn forwarded_poll_streams_large_body_and_retains_admission() {
    let in_flight = Rc::new(Cell::new(0));
    let guard = ForwardGuard::admit(&in_flight).expect("forward admitted");
    let polled = Rc::new(Cell::new(0));
    let observed = Rc::clone(&polled);
    let chunk = Bytes::from(vec![0; 1024 * 1024]);
    let stream = futures::stream::iter((0..65).map(move |_| {
        observed.set(observed.get() + 1);
        Ok::<_, cyper::Error>(chunk.clone())
    }));
    let response = retain_forward_guard(
        Response::new(stream_partition_body(stream)),
        guard,
        FORWARD_ATTEMPT_TIMEOUT,
    );
    assert_eq!(polled.get(), 0);
    assert_eq!(in_flight.get(), 1);
    let mut stream = response.into_body().into_data_stream();
    let mut received = 0;
    while let Some(chunk) = stream.next().await {
        received += chunk.expect("successful chunk").len();
    }
    assert_eq!(received, 65 * 1024 * 1024);
    assert_eq!(in_flight.get(), 0);
}

#[compio::test]
async fn dropping_forwarded_poll_body_releases_admission() {
    const CANCEL_TURN: Duration = Duration::from_millis(1);
    let in_flight = Rc::new(Cell::new(0));
    let guard = ForwardGuard::admit(&in_flight).expect("forward admitted");
    let response = retain_forward_guard(
        Response::new(stream_partition_body(futures::stream::pending())),
        guard,
        FORWARD_ATTEMPT_TIMEOUT,
    );
    assert_eq!(in_flight.get(), 1);
    drop(response);
    compio::time::sleep(CANCEL_TURN).await;
    assert_eq!(in_flight.get(), 0);
}

#[compio::test]
async fn a_progressing_forwarded_poll_outlives_the_idle_timeout() {
    const IDLE_TIMEOUT: Duration = Duration::from_millis(200);
    const CHUNK_DELAY: Duration = Duration::from_millis(50);
    const CHUNKS: usize = 8;
    let in_flight = Rc::new(Cell::new(0));
    let guard = ForwardGuard::admit(&in_flight).expect("forward admitted");
    let stream = futures::stream::iter(0..CHUNKS).then(|_| async {
        compio::time::sleep(CHUNK_DELAY).await;
        Ok::<_, cyper::Error>(Bytes::from_static(b"chunk"))
    });
    let response = retain_forward_guard(
        Response::new(stream_partition_body(stream)),
        guard,
        IDLE_TIMEOUT,
    );
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("progressing body must not expire");
    assert_eq!(body.as_ref(), b"chunk".repeat(CHUNKS));
    assert_eq!(in_flight.get(), 0);
}

#[compio::test]
async fn an_unread_forwarded_poll_expires_and_releases_upstream() {
    const BODY_TIMEOUT: Duration = Duration::from_millis(10);
    let in_flight = Rc::new(Cell::new(0));
    let guard = ForwardGuard::admit(&in_flight).expect("forward admitted");
    let upstream = Rc::new(());
    let held = Rc::clone(&upstream);
    let stream = futures::stream::unfold(held, |held| async move {
        Some((Ok::<_, cyper::Error>(Bytes::from_static(b"chunk")), held))
    });
    let response = retain_forward_guard(
        Response::new(stream_partition_body(stream)),
        guard,
        BODY_TIMEOUT,
    );
    compio::time::sleep(BODY_TIMEOUT * 3).await;
    assert_eq!(in_flight.get(), 0, "unread bodies must release admission");
    assert_eq!(Rc::strong_count(&upstream), 1, "upstream must be dropped");
    assert!(to_bytes(response.into_body(), usize::MAX).await.is_err());
}

#[compio::test]
async fn forwarded_poll_accepts_large_http_content_length() {
    install_default_crypto_provider();
    let forward =
        build_forward_state(&HttpTlsConfig::default(), 1024, None).expect("forward client");
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("HTTP listener");
    let address = listener.local_addr().expect("listener address");
    let server = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().expect("client connection");
        socket
            .set_write_timeout(Some(Duration::from_secs(10)))
            .expect("write timeout");
        drop(read_request_head(&mut socket));
        write!(socket, "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n", 65 * 1024 * 1024)
            .expect("response headers");
        let chunk = vec![0; 1024 * 1024];
        for _ in 0..65 {
            socket.write_all(&chunk).expect("response chunk");
        }
    });
    let response = forward
        .client
        .get(format!("http://{address}/messages"))
        .expect("poll request")
        .send()
        .await
        .expect("poll response");
    assert_eq!(response.content_length(), Some(65 * 1024 * 1024));
    let AttemptOutcome::Relay(response) =
        classify_forwarded_reply(response, RelayKind::Partition(PartitionEffect::Read)).await
    else {
        panic!("successful poll must not be retried")
    };
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[CONTENT_TYPE], "application/json");
    let mut stream = response.into_body().into_data_stream();
    let mut received = 0;
    while let Some(chunk) = stream.next().await {
        received += chunk.expect("response chunk").len();
    }
    assert_eq!(received, 65 * 1024 * 1024);
    server.join().expect("HTTP server finished");
}

const BUDGET: Duration = Duration::from_secs(5);
const SHORT_BUDGET: Duration = Duration::from_millis(300);
const NO_CONTEXT: PartitionContext = PartitionContext {
    incarnation: 0,
    owner_generation: 0,
    metadata_op: 0,
};

fn partition_request(hop: PartitionHop, budget: Duration) -> PartitionRequest {
    PartitionRequest {
        method: Method::POST,
        headers: HeaderMap::new(),
        path_and_query: SEND_PATH.to_owned(),
        body: Bytes::new(),
        deferred: false,
        hop,
        deadline: Instant::now() + budget,
    }
}

fn target() -> PartitionHop {
    PartitionHop::Target(PartitionRoute {
        partition_id: 0,
        context: NO_CONTEXT,
        configuration_epoch: 0,
        budget: BUDGET,
    })
}

/// Serve `request` on a node that holds no partition, with a local attempt
/// that answers `outcome` every time. Returns the answer, the local
/// attempts and the primary lookups.
async fn serve(
    request: &PartitionRequest,
    first: FirstAttempt,
    outcome: impl Fn() -> Result<Response, PartitionWriteError>,
) -> (Result<Response, PartitionWriteError>, u64, u64) {
    let state = read_state();
    let attempts = Cell::new(0);
    let served = serve_partition(
        &state,
        request,
        IggyNamespace::new(1, 1, 0),
        NO_CONTEXT,
        PartitionEffect::Write,
        first,
        async || {
            attempts.set(attempts.get() + 1);
            outcome()
        },
    )
    .await;
    let probes = state.metrics.partition_primary_probes.get();
    (served, attempts.get(), probes)
}

#[compio::test]
async fn given_a_request_its_owner_serves_when_routing_should_take_no_primary_lookup() {
    for hop in [PartitionHop::Contacted, target(), PartitionHop::Unrouted] {
        let (served, attempts, probes) =
            serve(&partition_request(hop, BUDGET), FirstAttempt::Local, || {
                Ok(StatusCode::CREATED.into_response())
            })
            .await;
        assert_eq!(
            served.ok().map(|response| response.status()),
            Some(StatusCode::CREATED),
            "{hop:?}"
        );
        assert_eq!((attempts, probes), (1, 0), "{hop:?}");
    }
}

/// A hop target that lags a move still sees itself as a primary of the
/// sealed source, so it must not serve a route chosen for the new voters.
#[compio::test]
async fn given_a_route_of_another_epoch_when_a_hop_target_serves_should_refuse_with_its_own_primary()
 {
    for (local_epoch, served) in [(0, false), (1, true)] {
        let (sender, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
        let state = read_state_on(Some(sender), None);
        let request = partition_request(
            PartitionHop::Target(PartitionRoute {
                partition_id: 0,
                context: NO_CONTEXT,
                configuration_epoch: 1,
                budget: BUDGET,
            }),
            BUDGET,
        );
        let attempts = Cell::new(0);
        let mut answer = pin!(serve_partition(
            &state,
            &request,
            IggyNamespace::new(1, 1, 0),
            NO_CONTEXT,
            PartitionEffect::Write,
            FirstAttempt::Local,
            async || -> Result<Response, PartitionWriteError> {
                attempts.set(attempts.get() + 1);
                Ok(StatusCode::CREATED.into_response())
            },
        ));
        assert!(poll!(answer.as_mut()).is_pending());
        let Ok(ShardFrame::Lifecycle(LifecycleFrame::PartitionRead { reply, .. })) =
            owner_inbox.try_recv()
        else {
            panic!("a hop target of a moved partition looks its own epoch up");
        };
        reply
            .try_send(PartitionReadReply::Primary {
                configuration_epoch: local_epoch,
                view: 9,
                primary: 0,
            })
            .unwrap();
        let response = answer.await.expect("the hop target answers");
        if served {
            assert_eq!(response.status(), StatusCode::CREATED);
        } else {
            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(
                response.headers().get(PARTITION_PRIMARY_HEADER),
                Some(&HeaderValue::from_static("0,9,0")),
                "the refusal names the primary of its own epoch"
            );
        }
        assert_eq!(attempts.get(), u32::from(served), "epoch {local_epoch}");
    }
}

#[compio::test]
async fn given_an_outcome_that_is_not_a_gate_refusal_when_routing_should_answer_it_once() {
    let missing_reply = || Err(PartitionWriteError::Timeout(Operation::SendMessages));
    let (served, attempts, probes) = serve(
        &partition_request(PartitionHop::Contacted, BUDGET),
        FirstAttempt::Local,
        missing_reply,
    )
    .await;
    assert!(matches!(served, Err(PartitionWriteError::Timeout(_))));
    assert_eq!((attempts, probes), (1, 0));

    let maybe_committed = || {
        Err(PartitionWriteError::Rejected(
            IggyError::TransientNotCommitted,
        ))
    };
    let (served, attempts, probes) = serve(
        &partition_request(PartitionHop::Contacted, BUDGET),
        FirstAttempt::Local,
        maybe_committed,
    )
    .await;
    assert!(matches!(
        served,
        Err(PartitionWriteError::Rejected(
            IggyError::TransientNotCommitted
        ))
    ));
    assert_eq!((attempts, probes), (1, 0));

    let refused = || Err(PartitionWriteError::Rejected(IggyError::NotPrimary));
    let (served, attempts, probes) = serve(
        &partition_request(target(), BUDGET),
        FirstAttempt::Local,
        refused,
    )
    .await;
    let Ok(response) = served else {
        panic!("a hop target answers its owner's refusal itself");
    };
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(
        !response.headers().contains_key(PARTITION_PRIMARY_HEADER),
        "a target without a primary in view names none"
    );
    assert_eq!(
        (attempts, probes),
        (1, 1),
        "a hop target looks its view up for the refusal and never relays"
    );
}

/// A relay reaching a sealed source past its cut must not hold the slot until
/// the deadline. The owner refuses the primary lookup as transient, and the
/// route epoch check answers `NotPrimary` at once so the relay bounces back.
#[compio::test]
async fn given_a_sealed_source_relay_target_when_routing_by_epoch_should_refuse_not_primary_at_once()
 {
    let (sender, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
    let state = read_state_on(Some(sender), None);
    let request = partition_request(
        PartitionHop::Target(PartitionRoute {
            partition_id: 0,
            context: NO_CONTEXT,
            configuration_epoch: 1,
            budget: BUDGET,
        }),
        BUDGET,
    );
    let attempts = Cell::new(0);
    let mut answer = pin!(serve_partition(
        &state,
        &request,
        IggyNamespace::new(1, 1, 0),
        NO_CONTEXT,
        PartitionEffect::Write,
        FirstAttempt::Local,
        async || -> Result<Response, PartitionWriteError> {
            attempts.set(attempts.get() + 1);
            Ok(StatusCode::CREATED.into_response())
        },
    ));
    assert!(poll!(answer.as_mut()).is_pending());
    let Ok(ShardFrame::Lifecycle(LifecycleFrame::PartitionRead { reply, .. })) =
        owner_inbox.try_recv()
    else {
        panic!("the route epoch check looks the owner up");
    };
    reply
        .try_send(PartitionReadReply::Rejected(
            IggyError::TransientNotAccepted,
        ))
        .unwrap();
    let response = answer.await.expect("the sealed source answers");
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(
        !response.headers().contains_key(PARTITION_PRIMARY_HEADER),
        "a refusing copy names no primary"
    );
    assert_eq!(attempts.get(), 0, "the relay never ran locally");
}

/// A relay reaching a copy whose history a delete fence removed answers the
/// owner's own `HistoryUnavailable` at once rather than polling to the deadline.
#[compio::test]
async fn given_a_deleted_history_relay_target_when_routing_by_epoch_should_answer_history_unavailable()
 {
    let (sender, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
    let state = read_state_on(Some(sender), None);
    let request = partition_request(
        PartitionHop::Target(PartitionRoute {
            partition_id: 0,
            context: NO_CONTEXT,
            configuration_epoch: 1,
            budget: BUDGET,
        }),
        BUDGET,
    );
    let attempts = Cell::new(0);
    let mut answer = pin!(serve_partition(
        &state,
        &request,
        IggyNamespace::new(1, 1, 0),
        NO_CONTEXT,
        PartitionEffect::Write,
        FirstAttempt::Local,
        async || -> Result<Response, PartitionWriteError> {
            attempts.set(attempts.get() + 1);
            Ok(StatusCode::CREATED.into_response())
        },
    ));
    assert!(poll!(answer.as_mut()).is_pending());
    let Ok(ShardFrame::Lifecycle(LifecycleFrame::PartitionRead { reply, .. })) =
        owner_inbox.try_recv()
    else {
        panic!("the route epoch check looks the owner up");
    };
    reply
        .try_send(PartitionReadReply::Rejected(IggyError::HistoryUnavailable))
        .unwrap();
    let response = answer.await.expect("the deleted history answers");
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(attempts.get(), 0, "the relay never ran locally");
}

/// A lookup-first contact whose owner reports the history as deleted answers at
/// once: the lookup will never name a primary here, so it must not poll out the
/// deadline into a 503.
#[compio::test]
async fn given_a_deleted_history_when_looking_up_the_primary_should_answer_at_once() {
    let (sender, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
    let state = read_state_on(Some(sender), None);
    let request = partition_request(PartitionHop::Contacted, BUDGET);
    let attempts = Cell::new(0);
    let mut answer = pin!(serve_partition(
        &state,
        &request,
        IggyNamespace::new(1, 1, 0),
        NO_CONTEXT,
        PartitionEffect::Write,
        FirstAttempt::Lookup,
        async || -> Result<Response, PartitionWriteError> {
            attempts.set(attempts.get() + 1);
            Ok(StatusCode::CREATED.into_response())
        },
    ));
    assert!(poll!(answer.as_mut()).is_pending());
    let Ok(ShardFrame::Lifecycle(LifecycleFrame::PartitionRead { reply, .. })) =
        owner_inbox.try_recv()
    else {
        panic!("a lookup-first contact looks the owner up");
    };
    reply
        .try_send(PartitionReadReply::Rejected(IggyError::HistoryUnavailable))
        .unwrap();
    let response = answer.await.expect("the deleted history answers");
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        attempts.get(),
        0,
        "no local attempt and no poll to the deadline"
    );
}

/// A `?ack=none` write whose owner reports the history as deleted surfaces the
/// deny, so the caller is answered instead of polling for a primary.
#[compio::test]
async fn given_a_deleted_history_when_requiring_the_local_primary_should_surface_it() {
    let (sender, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
    let state = read_state_on(Some(sender), None);
    let mut answer = pin!(require_local_primary(
        &state,
        IggyNamespace::new(1, 1, 0),
        Instant::now() + BUDGET,
    ));
    assert!(poll!(answer.as_mut()).is_pending());
    let Ok(ShardFrame::Lifecycle(LifecycleFrame::PartitionRead { reply, .. })) =
        owner_inbox.try_recv()
    else {
        panic!("require_local_primary looks the owner up");
    };
    reply
        .try_send(PartitionReadReply::Rejected(IggyError::HistoryUnavailable))
        .unwrap();
    assert_eq!(answer.await, Err(IggyError::HistoryUnavailable));
}

#[compio::test]
async fn given_an_idle_relay_connection_when_dns_fails_should_reuse_the_socket() {
    const HOST: &str = "pooled.invalid";
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let state = state_with_metadata_primary_at(address, Some(HOST));
    let target = ReplicaEndpoint::new(HOST, address.port()).unwrap();
    let server = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        for _ in 0..2 {
            let head = read_request_head(&mut socket);
            assert!(head.contains(HOST));
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                .unwrap();
        }
    });
    let primary = PartitionPrimary {
        configuration_epoch: 0,
        view: 0,
        replica: 0,
    };
    for answer in [Ok(address.ip()), Err(std::io::ErrorKind::NotFound.into())] {
        let selection = state.forward.peers.share(&target, || async move { answer });
        let outcome = relay_to_primary(
            &state,
            &partition_request(PartitionHop::Contacted, BUDGET),
            IggyNamespace::new(1, 1, 0),
            primary,
            NO_CONTEXT,
            PartitionEffect::Write,
            &mut None,
        )
        .await;
        let AttemptOutcome::Relay(response) = outcome else {
            panic!("a healthy pooled connection must survive a DNS outage")
        };
        assert_eq!(response.status(), StatusCode::OK);
        drop(selection);
    }
    server.join().unwrap();
}

#[compio::test]
async fn given_slow_shared_address_selection_when_relaying_should_sign_only_the_remaining_time() {
    const HOST: &str = "primary.invalid";
    const SELECTION_DELAY: Duration = Duration::from_millis(50);
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let state = state_with_metadata_primary_at(address, Some(HOST));
    let target = ReplicaEndpoint::new(HOST, address.port()).unwrap();
    let peers = &state.forward.peers;
    let (release, stalled) = oneshot::channel();
    let lookup = peers.share(&target, || async move { Ok(stalled.await.unwrap()) });
    let server = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        let head = read_request_head(&mut socket);
        socket
            .write_all(plain_reply(StatusCode::OK).as_bytes())
            .unwrap();
        head
    });

    let primary = PartitionPrimary {
        configuration_epoch: 0,
        view: 0,
        replica: 0,
    };
    let request = partition_request(PartitionHop::Contacted, BUDGET);
    let mut guard = None;
    let relay = relay_to_primary(
        &state,
        &request,
        IggyNamespace::new(1, 1, 0),
        primary,
        NO_CONTEXT,
        PartitionEffect::Write,
        &mut guard,
    );
    let early = async {
        assert!(
            compio::time::timeout(SELECTION_DELAY, lookup)
                .await
                .is_err()
        );
        release.send(address.ip()).unwrap();
    };
    let (answer, ()) = futures::join!(relay, early);
    let AttemptOutcome::Relay(response) = answer else {
        panic!("the remaining waiter must use the selected peer")
    };
    assert_eq!(response.status(), StatusCode::OK);
    let head = server.join().unwrap();
    assert!(head.contains(&target.to_string()));
    let route = head
        .lines()
        .filter_map(|line| line.split_once(':'))
        .find(|(name, _)| PARTITION_ROUTE_HEADER == *name)
        .expect("partition route")
        .1
        .trim()
        .parse::<PartitionRoute>()
        .unwrap();
    assert!(route.budget <= BUDGET.saturating_sub(RELAY_MARGIN + SELECTION_DELAY));
    assert!(!route.budget.is_zero());
}

#[test]
fn partition_primary_header_round_trips_and_refuses_malformed_values() {
    let primary = PartitionPrimary {
        configuration_epoch: 1,
        view: 7,
        replica: 2,
    };
    let refusal = not_primary(Some(primary));
    let header = refusal
        .headers()
        .get(PARTITION_PRIMARY_HEADER)
        .expect("the refusal names its primary");
    assert_eq!(header, "1,7,2");
    assert_eq!(header.to_str().unwrap().parse(), Ok(primary));
    assert!(
        !not_primary(None)
            .headers()
            .contains_key(PARTITION_PRIMARY_HEADER)
    );
    for malformed in [
        "", "7,2", "1,7,", "1,,2", "1,7,2,1", "1,7,256", "1,-1,2", "1,x,2", "1,+7,2", "1,7,+2",
        "1,07,2", "+1,7,2", "01,7,2",
    ] {
        assert_eq!(
            malformed.parse::<PartitionPrimary>(),
            Err(IggyError::InvalidCommand),
            "{malformed:?}"
        );
    }
}

#[test]
fn given_a_refusal_hint_when_choosing_the_next_hop_should_follow_only_a_newer_view() {
    let relayed_by = PartitionPrimary {
        configuration_epoch: 0,
        view: 5,
        replica: 1,
    };
    let at = |view| PartitionPrimary {
        configuration_epoch: 0,
        view,
        replica: 2,
    };
    assert_eq!(relayed_by.newer(Some(at(6))), Some(at(6)));
    assert_eq!(relayed_by.newer(Some(at(5))), None);
    assert_eq!(relayed_by.newer(Some(at(4))), None);
    assert_eq!(relayed_by.newer(None), None);
}

/// A sealed source keeps running view changes after its cut, so its views
/// can pass those of the voters that replaced it.
#[test]
fn given_a_refusal_hint_across_a_move_when_choosing_the_next_hop_should_follow_only_a_newer_epoch()
{
    let at = |configuration_epoch, view| PartitionPrimary {
        configuration_epoch,
        view,
        replica: 2,
    };
    let target = at(1, 3);
    assert_eq!(at(0, 9).newer(Some(target)), Some(target));
    assert_eq!(
        target.newer(Some(at(0, 9))),
        None,
        "a higher view of the sealed source"
    );
    assert_eq!(target.newer(Some(at(1, 4))), Some(at(1, 4)));
}

#[test]
fn given_a_not_primary_refusal_with_a_hint_when_classifying_should_retry_by_it() {
    let hint = PartitionPrimary {
        configuration_epoch: 0,
        view: 9,
        replica: 0,
    };
    let body = Bytes::from(format!(
        r#"{{"id":{},"code":"x","reason":"x","field":null}}"#,
        IggyError::NotPrimary.as_code()
    ));
    let outcome = classify_reply(
        StatusCode::SERVICE_UNAVAILABLE,
        Vec::new(),
        body,
        RelayKind::Partition(PartitionEffect::Write),
        Some(hint),
    );
    assert!(matches!(outcome, AttemptOutcome::Retry(Some(retry)) if retry == hint));
    let outcome = classify_reply(
        StatusCode::CREATED,
        Vec::new(),
        Bytes::new(),
        RelayKind::Partition(PartitionEffect::Write),
        Some(hint),
    );
    assert!(
        matches!(outcome, AttemptOutcome::Relay(_)),
        "a hint never turns an answer into a retry"
    );
}

/// The read behind the primary lookup has a reply budget of its own, longer
/// than a short request. An owner shard that does not answer must not hold
/// the request for it.
#[compio::test]
async fn given_an_owner_that_does_not_answer_the_primary_lookup_when_routing_should_answer_at_the_deadline()
 {
    let (sender, _owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
    let state = read_state_on(Some(sender), None);
    let request = partition_request(PartitionHop::Contacted, SHORT_BUDGET);
    let started = Instant::now();

    let served: Result<Response, PartitionWriteError> = serve_partition(
        &state,
        &request,
        IggyNamespace::new(1, 1, 0),
        NO_CONTEXT,
        PartitionEffect::Write,
        FirstAttempt::Lookup,
        async || panic!("no primary is in view"),
    )
    .await;

    let Ok(response) = served else {
        panic!("the deadline answers the request");
    };
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(
        started.elapsed() < BUDGET,
        "the lookup held the request for {:?}",
        started.elapsed()
    );
}

#[compio::test]
async fn given_a_gate_refusal_without_a_primary_in_view_when_routing_should_wait_for_one_until_the_deadline()
 {
    for refusal in [IggyError::NotPrimary, IggyError::TransientNotAccepted] {
        let refused = || Err(PartitionWriteError::Rejected(refusal.clone()));
        let (served, attempts, probes) = serve(
            &partition_request(PartitionHop::Contacted, SHORT_BUDGET),
            FirstAttempt::Local,
            refused,
        )
        .await;
        let Ok(response) = served else {
            panic!("the deadline answers a {refusal:?} refusal");
        };
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(response.headers().contains_key(RETRY_AFTER));
        assert_eq!(
            attempts, 1,
            "a {refusal:?} refusal must not run again before a primary is in view"
        );
        assert!(
            probes > 1,
            "the lookup must wait for a view, looked {probes} times"
        );
    }
}

#[compio::test]
async fn given_a_write_that_would_register_a_session_here_when_routing_should_look_the_primary_up_first()
 {
    let created = || Ok(StatusCode::CREATED.into_response());
    let (served, attempts, probes) = serve(
        &partition_request(PartitionHop::Contacted, SHORT_BUDGET),
        FirstAttempt::Lookup,
        created,
    )
    .await;
    let Ok(response) = served else {
        panic!("the deadline answers a write that found no primary");
    };
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        attempts, 0,
        "the write must not run here before a lookup names this replica"
    );
    assert!(
        probes > 1,
        "the lookup must wait for a view, looked {probes} times"
    );

    for hop in [target(), PartitionHop::Unrouted] {
        let (served, attempts, probes) = serve(
            &partition_request(hop, BUDGET),
            FirstAttempt::Lookup,
            created,
        )
        .await;
        assert_eq!(
            served.ok().map(|response| response.status()),
            Some(StatusCode::CREATED),
            "{hop:?}"
        );
        assert_eq!((attempts, probes), (1, 0), "{hop:?} serves first");
    }
}

const PEER: u8 = 1;

fn text_reply(status: StatusCode, body: &str) -> String {
    format!(
        "HTTP/1.1 {status}\r\ncontent-type: text/plain; charset=utf-8\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    )
}

async fn error_code_of(response: Response) -> String {
    let body = to_bytes(response.into_body(), RESPONSE_BODY_LIMIT)
        .await
        .expect("error body");
    let error: serde_json::Value = serde_json::from_slice(&body).expect("JSON error");
    error["code"].as_str().expect("error code").to_owned()
}

#[compio::test]
async fn given_metrics_of_a_named_node_when_relaying_should_answer_with_its_exposition() {
    const EXPOSITION: &str = "# TYPE streams gauge\nstreams 4\n# EOF\n";
    let (address, server) = answer_with(vec![text_reply(StatusCode::OK, EXPOSITION)]);
    let state = state_with_node_at(PEER, address, None);

    let response = relay_node_metrics(&state, &HeaderMap::new(), PEER).await;

    server.join().expect("the node answered");
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers().get(CONTENT_TYPE),
        Some(&HeaderValue::from_static("text/plain; charset=utf-8"))
    );
    let body = to_bytes(response.into_body(), RESPONSE_BODY_LIMIT)
        .await
        .expect("body");
    assert_eq!(body, EXPOSITION);
    assert_eq!(state.forward.in_flight.get(), 0);
}

#[compio::test]
async fn given_a_node_that_refuses_the_bearer_when_relaying_metrics_should_not_answer_401() {
    let (address, server) = answer_with(vec![text_reply(StatusCode::UNAUTHORIZED, "")]);
    let state = state_with_node_at(PEER, address, None);

    let response = relay_node_metrics(&state, &HeaderMap::new(), PEER).await;

    server.join().expect("the node answered");
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(error_code_of(response).await, "node_refused_credential");
}

#[compio::test]
async fn given_a_node_that_is_down_when_relaying_metrics_should_answer_unreachable() {
    let listener = std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).expect("bind");
    let address = listener.local_addr().expect("address");
    drop(listener);
    let state = state_with_node_at(PEER, address, None);

    let response = relay_node_metrics(&state, &HeaderMap::new(), PEER).await;

    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(error_code_of(response).await, "node_unreachable");
    assert_eq!(state.forward.in_flight.get(), 0);
}

#[compio::test]
async fn given_a_relayed_scrape_when_it_names_another_node_should_not_relay_it_on() {
    let address = SocketAddr::from(([127, 0, 0, 1], 9));
    let state = state_with_node_at(PEER, address, None);
    let mut headers = HeaderMap::new();
    headers.insert(FORWARDED_HEADER, FORWARDED_VALUE);

    let response = relay_node_metrics(&state, &headers, PEER).await;

    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(error_code_of(response).await, "node_mismatch");
}

/// A target with a stalled shard answers once its client count gave up on it.
#[compio::test]
async fn given_a_node_with_a_stalled_shard_when_relaying_metrics_should_wait_for_its_answer() {
    let listener = std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).expect("bind");
    let address = listener.local_addr().expect("address");
    let server = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().expect("client connection");
        drop(read_request_head(&mut socket));
        std::thread::sleep(LIST_CLIENTS_GATHER_TIMEOUT + Duration::from_millis(200));
        socket
            .write_all(text_reply(StatusCode::OK, "# EOF\n").as_bytes())
            .expect("reply");
    });
    let state = state_with_node_at(PEER, address, None);

    let response = relay_node_metrics(&state, &HeaderMap::new(), PEER).await;

    server.join().expect("the node answered");
    assert_eq!(response.status(), StatusCode::OK);
}

#[compio::test]
async fn given_metrics_over_the_body_limit_when_relaying_should_name_the_limit() {
    let reply = format!(
        "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
        RESPONSE_BODY_LIMIT + 1
    );
    let (address, server) = answer_with(vec![reply]);
    let state = state_with_node_at(PEER, address, None);

    let response = relay_node_metrics(&state, &HeaderMap::new(), PEER).await;

    server.join().expect("the node answered");
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    assert_eq!(error_code_of(response).await, "metrics_too_large");
}

#[compio::test]
async fn given_no_shared_key_material_when_relaying_metrics_should_say_why() {
    let address = SocketAddr::from(([127, 0, 0, 1], 9));
    let mut state = state_with_node_at(PEER, address, None);
    Rc::get_mut(&mut state)
        .expect("one state owner")
        .forward
        .relay_key = None;

    let response = relay_node_metrics(&state, &HeaderMap::new(), PEER).await;

    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(error_code_of(response).await, "relay_unavailable");
}

#[compio::test]
async fn given_a_node_outside_the_roster_when_relaying_metrics_should_answer_not_found() {
    let address = SocketAddr::from(([127, 0, 0, 1], 9));
    let state = state_with_node_at(PEER, address, None);

    let response = relay_node_metrics(&state, &HeaderMap::new(), PEER + 1).await;

    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}
