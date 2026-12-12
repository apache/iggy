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

//! Tests the request handlers in process, without an Iggy bridge: the answer to each API key
//! at its supported versions, the stub answers, and the malformed requests that close the
//! connection or answer `INVALID_REQUEST`.
#![expect(
    clippy::expect_used,
    clippy::let_underscore_untyped,
    clippy::panic,
    clippy::unwrap_used,
    unused_results,
    reason = "test code stops at the first broken assumption and discards the results that it \
              does not assert on"
)]

#[path = "common/codec.rs"]
mod codec;
#[path = "common/fixtures.rs"]
mod fixtures;
#[path = "common/scope.rs"]
mod scope;
#[path = "common/tcp.rs"]
mod tcp;
#[path = "common/wire.rs"]
mod wire;

use std::sync::Arc;

use bytes::Bytes;
use iggy_kafka_wire::describe_log_dirs;
use kafka_protocol::messages::{DescribeLogDirsRequest, DescribeLogDirsResponse, MetadataResponse};
use kafka_protocol::protocol::Decodable;

use iggy_gateway_kafka::auth::AuthenticatedPrincipal;
use iggy_gateway_kafka::cluster_id::ClusterId;
use iggy_gateway_kafka::protocol::api::{
    API_KEY_API_VERSIONS, API_KEY_CREATE_PARTITIONS, API_KEY_CREATE_TOPICS, API_KEY_DELETE_TOPICS,
    API_KEY_DESCRIBE_LOG_DIRS, API_KEY_FETCH, API_KEY_LIST_OFFSETS, API_KEY_METADATA,
    API_KEY_PRODUCE, BrokerAdvertise, Brokers, ConnectionState, ERROR_CLUSTER_AUTHORIZATION_FAILED,
    ERROR_INVALID_REQUEST, ERROR_NONE, ERROR_NOT_CONTROLLER, ERROR_NOT_LEADER_OR_FOLLOWER,
    ERROR_REBOOTSTRAP_REQUIRED, ERROR_UNKNOWN_TOPIC_OR_PARTITION, ERROR_UNSUPPORTED_VERSION,
    GatewayState, handle_connection_request, handle_request, handle_request_bounded,
    is_supported_version, supported_api_ranges,
};

use codec::Decoder;
use fixtures::load_fixture_body_or_skip;
use scope::default_broker;
use tcp::{build_metadata_legacy_request, build_produce_v3_body};
use wire::{
    build_api_versions_flexible_request, build_api_versions_v5_request,
    build_create_partitions_request, build_delete_topics_request_with_name,
    build_metadata_all_topics_legacy, build_metadata_flexible_request,
    build_metadata_flexible_request_v10, build_metadata_legacy_request_for_version,
    build_produce_legacy_request,
};

// ── ApiVersions ─────────────────────────────────────────────────────────────

#[tokio::test]
async fn api_versions_v1_response_non_flexible_format() {
    let body = handle_request(API_KEY_API_VERSIONS, 1, Bytes::new(), &default_broker())
        .await
        .expect_response("test request has acks != 0 and expects a response");
    let mut d = Decoder::new(body);

    assert_eq!(d.read_i16().unwrap(), 0); // error_code

    // Non-flexible: i32 array count
    let count = d.read_i32().unwrap();
    assert!(count >= 2);
    let mut keys = Vec::new();
    for _ in 0..count {
        keys.push(d.read_i16().unwrap());
        d.read_i16().unwrap(); // min
        d.read_i16().unwrap(); // max
    }
    assert_eq!(d.read_i32().unwrap(), 0); // throttle_time_ms

    let expected_keys: Vec<i16> = supported_api_ranges().iter().map(|r| r.api_key).collect();
    for k in expected_keys {
        assert!(keys.contains(&k));
    }
}

#[tokio::test]
async fn api_versions_v3_response_flexible_format() {
    let body = handle_request(
        API_KEY_API_VERSIONS,
        3,
        build_api_versions_flexible_request("apache-iggy", "0.1.0"),
        &default_broker(),
    )
    .await
    .expect_response("test request has acks != 0 and expects a response");
    let mut d = Decoder::new(body);

    assert_eq!(d.read_i16().unwrap(), 0); // error_code

    // Flexible: varint(len+1) compact array
    let count_plus_one = d.read_varint().unwrap();
    assert!(count_plus_one >= 3); // at least 2 entries → varint = 3+
    let count = i32::try_from(count_plus_one - 1).expect("api count fits i32");

    let mut keys = Vec::new();
    for _ in 0..count {
        keys.push(d.read_i16().unwrap());
        d.read_i16().unwrap(); // min
        d.read_i16().unwrap(); // max
        d.read_tagged_fields().unwrap(); // per-entry tagged fields
    }
    assert_eq!(d.read_i32().unwrap(), 0); // throttle_time_ms
    d.read_tagged_fields().unwrap(); // top-level tagged fields

    let expected_keys: Vec<i16> = supported_api_ranges().iter().map(|r| r.api_key).collect();
    for k in expected_keys {
        assert!(keys.contains(&k));
    }
}

/// `kafka-protocol` encodes `ApiVersions` only up to v4, and v5 adds no response field, so a v5
/// request gets the v4 body.
#[tokio::test]
async fn api_versions_v5_answers_with_the_v4_body() {
    let v4 = handle_request(
        API_KEY_API_VERSIONS,
        4,
        build_api_versions_flexible_request("iggy-test", "0.1.0"),
        &default_broker(),
    )
    .await
    .expect_response("ApiVersions v4 answers");
    let v5 = handle_request(
        API_KEY_API_VERSIONS,
        5,
        build_api_versions_v5_request(None, -1),
        &default_broker(),
    )
    .await
    .expect_response("ApiVersions v5 answers");
    assert_eq!(v4, v5);
    assert_eq!(Decoder::new(v5).read_i16().unwrap(), ERROR_NONE);
}

/// KIP-1242: a Java client from 4.4 names the cluster and the node that its metadata gives for
/// this address. The gateway serves the request when both are its own, or when the client names
/// none, as it does on a connection to a bootstrap server.
#[tokio::test]
async fn api_versions_v5_naming_this_gateway_answers_the_versions() {
    let state = GatewayState::stub(8 * 1024 * 1024).with_node_id(2);
    let cluster_id = state.cluster_id.to_string();
    for body in [
        build_api_versions_v5_request(Some(&cluster_id), 2),
        build_api_versions_v5_request(None, -1),
    ] {
        let response = handle_request_bounded(&state, API_KEY_API_VERSIONS, 5, body)
            .await
            .expect_response("ApiVersions answers");
        let mut d = Decoder::new(response);
        assert_eq!(d.read_i16().unwrap(), ERROR_NONE);
        assert_eq!(
            usize::try_from(d.read_varint().unwrap() - 1).expect("api count fits usize"),
            supported_api_ranges().len()
        );
    }
}

/// KIP-1242: a client whose metadata names another node or another cluster for this address
/// gets `REBOOTSTRAP_REQUIRED`, as from a Kafka broker, and starts again from its bootstrap
/// servers.
#[tokio::test]
async fn api_versions_v5_naming_another_broker_asks_for_a_rebootstrap() {
    let state = GatewayState::stub(8 * 1024 * 1024).with_node_id(2);
    let cluster_id = state.cluster_id.to_string();
    let another_cluster = ClusterId::random().to_string();
    for (body, named) in [
        (
            build_api_versions_v5_request(Some(&cluster_id), 3),
            "another node",
        ),
        (
            build_api_versions_v5_request(Some(&another_cluster), 2),
            "another cluster",
        ),
    ] {
        let response = handle_request_bounded(&state, API_KEY_API_VERSIONS, 5, body)
            .await
            .expect_response("REBOOTSTRAP_REQUIRED is an answer, not a close");
        assert_eq!(
            Decoder::new(response).read_i16().unwrap(),
            ERROR_REBOOTSTRAP_REQUIRED,
            "{named}"
        );
    }
}

/// Kafka 4.4's `ApiVersionsRequest.isValid` takes `ClusterId` and `NodeId` together or not at all,
/// and a broker answers `INVALID_REQUEST` to a request that sets one of them.
#[tokio::test]
async fn api_versions_v5_naming_half_a_broker_is_an_invalid_request() {
    let state = GatewayState::stub(8 * 1024 * 1024).with_node_id(2);
    let cluster_id = state.cluster_id.to_string();
    for (body, named) in [
        (
            build_api_versions_v5_request(Some(&cluster_id), -1),
            "this cluster without a node",
        ),
        (
            build_api_versions_v5_request(None, 2),
            "this node without a cluster",
        ),
    ] {
        let response = handle_request_bounded(&state, API_KEY_API_VERSIONS, 5, body)
            .await
            .expect_response("INVALID_REQUEST is an answer, not a close");
        assert_eq!(
            Decoder::new(response).read_i16().unwrap(),
            ERROR_INVALID_REQUEST,
            "{named}"
        );
    }
}

/// Gateways without the bridge each draw their own cluster id, so a client that learned the
/// cluster from one of several names a cluster that the others do not have. The gateway compares
/// only the node then, and a client with the right node is served instead of being sent back to
/// its bootstrap servers on every connection.
#[tokio::test]
async fn api_versions_v5_on_one_of_several_gateways_without_the_bridge_compares_only_the_node() {
    let state = GatewayState::stub(8 * 1024 * 1024).with_node_id(2);
    let endpoint = |node: i32| BrokerAdvertise {
        host: format!("gateway-{node}.example"),
        port: 9092,
    };
    let connection =
        ConnectionState::for_listener(endpoint(2), false, false).with_brokers(Arc::new(Brokers {
            node_id: 2,
            peers: vec![(1, endpoint(1)), (3, endpoint(3))],
        }));
    let another_cluster = ClusterId::random().to_string();
    for (node_id, expected, named) in [
        (2, ERROR_NONE, "this node in another gateway's cluster"),
        (3, ERROR_REBOOTSTRAP_REQUIRED, "another node"),
    ] {
        let response = handle_connection_request(
            &state,
            &connection,
            None,
            API_KEY_API_VERSIONS,
            5,
            build_api_versions_v5_request(Some(&another_cluster), node_id),
        )
        .await
        .expect_response("ApiVersions answers");
        assert_eq!(
            Decoder::new(response).read_i16().unwrap(),
            expected,
            "{named}"
        );
    }
}

// ── Metadata ─────────────────────────────────────────────────────────────────

#[tokio::test]
async fn metadata_response_has_broker_array_and_topic_array() {
    let body = handle_request(
        API_KEY_METADATA,
        0,
        build_metadata_all_topics_legacy(0),
        &default_broker(),
    )
    .await
    .expect_response("test request has acks != 0 and expects a response");
    let mut d = Decoder::new(body);

    let broker_count = d.read_i32().unwrap();
    assert_eq!(broker_count, 1);
    let node_id = d.read_i32().unwrap();
    assert_eq!(node_id, 1);
    let host = d.read_nullable_string().unwrap().unwrap();
    assert_eq!(host, "127.0.0.1");
    let port = d.read_i32().unwrap();
    assert_eq!(port, 9093);

    let topic_count = d.read_i32().unwrap();
    assert_eq!(topic_count, 0);
}

#[tokio::test]
async fn metadata_empty_body_closes_connection() {
    assert!(
        handle_request(API_KEY_METADATA, 0, Bytes::new(), &default_broker())
            .await
            .is_close(),
        "empty Metadata body is malformed, not all-topics"
    );
}

#[tokio::test]
async fn api_versions_v3_empty_body_returns_invalid_request() {
    let body = handle_request(API_KEY_API_VERSIONS, 3, Bytes::new(), &default_broker())
        .await
        .expect_response("ApiVersions has a top-level error_code");
    let mut d = Decoder::new(body);
    assert_eq!(d.read_i16().unwrap(), ERROR_INVALID_REQUEST);
}

#[tokio::test]
async fn unsupported_metadata_version_closes_connection() {
    // Above max: a clamped v9 body is unparsable to a v99 client, so Close is the honest contract.
    assert!(
        handle_request(
            API_KEY_METADATA,
            99,
            build_metadata_flexible_request_v10(&["orders"]),
            &default_broker(),
        )
        .await
        .is_close(),
        "Metadata above supported max must close rather than return a clamped body"
    );
}

// ── Misc ────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn unknown_api_key_closes_connection() {
    let outcome = handle_request(999, 0, Bytes::new(), &default_broker()).await;
    assert!(
        outcome.is_close(),
        "unknown api_key must close (no parseable response schema)"
    );
}

#[test]
fn version_support_table_is_applied() {
    assert!(is_supported_version(API_KEY_API_VERSIONS, 5));
    assert!(!is_supported_version(API_KEY_API_VERSIONS, 6));
    assert!(is_supported_version(API_KEY_METADATA, 1));
    assert!(!is_supported_version(API_KEY_METADATA, -1));
}

#[tokio::test]
async fn apiversions_unsupported_version_uses_v0_encoding_without_throttle() {
    let body = handle_request(API_KEY_API_VERSIONS, 99, Bytes::new(), &default_broker())
        .await
        .expect_response("test request has acks != 0 and expects a response");
    // v0: error_code(2) + api_keys i32 count(4) + one 6-byte entry per scoped key - no
    // throttle_time_ms.
    let entries = scope::SCOPED_API_KEYS.len();
    assert_eq!(body.len(), 6 + entries * 6);
    let mut d = Decoder::new(body);
    assert_eq!(d.read_i16().unwrap(), ERROR_UNSUPPORTED_VERSION);
    assert_eq!(
        usize::try_from(d.read_i32().unwrap()).expect("api count fits usize"),
        entries
    );
    assert_eq!(d.remaining(), entries * 6);
}

#[tokio::test]
async fn produce_malformed_body_with_acks_one_closes() {
    // `acks` is unknown after a failed decode, so no reply is safe. Kafka closes too.
    let body = Bytes::from_static(&[
        0xff, 0xff, // null transactional_id
        0x00, 0x01, // acks = 1
        0x00, 0x00, 0x03, 0xe8, // timeout_ms
        0x00, 0x00, 0x00, 0x01, // one topic
    ]);
    assert!(
        handle_request(API_KEY_PRODUCE, 3, body, &default_broker())
            .await
            .is_close(),
        "malformed Produce body must close regardless of acks"
    );
}

#[tokio::test]
async fn fetch_malformed_body_returns_invalid_request() {
    let response = handle_request(
        API_KEY_FETCH,
        12,
        Bytes::from_static(&[
            0xff, 0xff, 0xff, 0xff, // replica_id
            0x00, 0x00, 0x00, 0x64, // max_wait_ms
            0x00, 0x00, 0x00, 0x01, // min_bytes
        ]),
        &default_broker(),
    )
    .await
    .expect_response("fetch must return error response");
    let mut d = Decoder::new(response);
    assert_eq!(d.read_i32().unwrap(), 0); // throttle
    assert_eq!(d.read_i16().unwrap(), ERROR_INVALID_REQUEST);
}

#[tokio::test]
async fn list_offsets_malformed_body_returns_invalid_request() {
    let response = handle_request(
        API_KEY_LIST_OFFSETS,
        6,
        Bytes::from_static(&[
            0xff, 0xff, 0xff, 0xff, // replica_id
            0x01, // isolation_level
            0x02, // compact topics count = one
            0x00, // null topic name
        ]),
        &default_broker(),
    )
    .await
    .expect_response("list offsets must return error response");
    let mut d = Decoder::new(response);
    assert_eq!(d.read_i32().unwrap(), 0); // throttle
    assert_eq!(d.read_varint().unwrap(), 2);
    assert_eq!(
        d.read_compact_nullable_string().unwrap(),
        Some(String::new())
    );
    assert_eq!(d.read_varint().unwrap(), 2);
    assert_eq!(d.read_i32().unwrap(), 0);
    assert_eq!(d.read_i16().unwrap(), ERROR_INVALID_REQUEST);
}

#[tokio::test]
async fn create_topics_malformed_body_returns_invalid_request() {
    let response = handle_request(
        API_KEY_CREATE_TOPICS,
        5,
        Bytes::from_static(&[
            0x02, // compact topics count = one
            0x00, // null compact topic name
        ]),
        &default_broker(),
    )
    .await
    .expect_response("create topics must return error response");
    let mut d = Decoder::new(response);
    assert_eq!(d.read_i32().unwrap(), 0);
    assert_eq!(d.read_varint().unwrap(), 2);
    assert_eq!(
        d.read_compact_nullable_string().unwrap(),
        Some(String::new())
    );
    assert_eq!(d.read_i16().unwrap(), ERROR_INVALID_REQUEST);
}

#[tokio::test]
async fn metadata_null_topic_name_closes_connection() {
    assert!(
        handle_request(
            API_KEY_METADATA,
            0,
            Bytes::from_static(&[
                0x00, 0x00, 0x00, 0x01, // one topic
                0xff, 0xff, // null topic name
            ]),
            &default_broker(),
        )
        .await
        .is_close(),
        "null topic name cannot be echoed in a Metadata response"
    );
}

// ── Full handler regression - every scoped API key x version through `handle_request` ──

#[tokio::test]
async fn handle_request_succeeds_for_every_supported_version_with_fixture() {
    for &(api_key, name, min_ver, max_ver) in scope::SCOPED_API_KEYS {
        if api_key == API_KEY_METADATA {
            for version in min_ver..=max_ver {
                let body = if version >= 9 {
                    wire::build_metadata_all_topics_flexible(version)
                } else {
                    build_metadata_all_topics_legacy(version)
                };
                let resp = handle_request(api_key, version, body, &default_broker())
                    .await
                    .expect_response("test request has acks != 0 and expects a response");
                assert!(
                    !resp.is_empty(),
                    "{name} v{version} returned empty response"
                );
            }
            continue;
        }
        if api_key == API_KEY_API_VERSIONS {
            for version in min_ver..=max_ver {
                let body = if version >= 5 {
                    build_api_versions_v5_request(None, -1)
                } else if version >= 3 {
                    build_api_versions_flexible_request("iggy-test", "0.1.0")
                } else {
                    Bytes::new()
                };
                let resp = handle_request(api_key, version, body, &default_broker())
                    .await
                    .expect_response("test request has acks != 0 and expects a response");
                assert!(
                    !resp.is_empty(),
                    "{name} v{version} returned empty response"
                );
            }
            continue;
        }

        for version in min_ver..=max_ver {
            let Some(body) = load_fixture_body_or_skip(api_key, name, version) else {
                continue;
            };
            let resp = handle_request(api_key, version, body, &default_broker())
                .await
                .expect_response("test request has acks != 0 and expects a response");
            assert!(
                !resp.is_empty(),
                "{name} v{version} returned empty response"
            );
        }
    }
}

#[tokio::test]
async fn produce_stub_response_returns_retriable_not_leader() {
    for version in 3i16..=9 {
        let Some(body) = load_fixture_body_or_skip(0, "Produce", version) else {
            continue;
        };
        let resp = handle_request(API_KEY_PRODUCE, version, body, &default_broker())
            .await
            .expect_response("test request has acks != 0 and expects a response");
        let flexible = version >= 9;
        let mut d = Decoder::new(resp);
        if flexible {
            let _topics = d.read_varint().unwrap();
            let _topic = d.read_compact_nullable_string().unwrap();
            let _parts = d.read_varint().unwrap();
        } else {
            let _topics = d.read_i32().unwrap();
            let _topic = d.read_nullable_string().unwrap();
            let _parts = d.read_i32().unwrap();
        }
        let _partition = d.read_i32().unwrap();
        assert_eq!(
            d.read_i16().unwrap(),
            ERROR_NOT_LEADER_OR_FOLLOWER,
            "Produce v{version}"
        );
    }
}

#[tokio::test]
async fn fetch_stub_response_returns_retriable_not_leader() {
    for version in 4i16..=12 {
        let Some(body) = load_fixture_body_or_skip(1, "Fetch", version) else {
            continue;
        };
        let resp = handle_request(API_KEY_FETCH, version, body, &default_broker())
            .await
            .expect_response("test request has acks != 0 and expects a response");
        let flexible = version >= 12;
        let mut d = Decoder::new(resp);
        if version >= 1 {
            let _throttle = d.read_i32().unwrap();
        }
        if version >= 7 {
            assert_eq!(d.read_i16().unwrap(), ERROR_NONE);
            let _session = d.read_i32().unwrap();
        }
        if flexible {
            let _topics = d.read_varint().unwrap();
            let _topic = d.read_compact_nullable_string().unwrap();
            let _parts = d.read_varint().unwrap();
        } else {
            let _topics = d.read_i32().unwrap();
            let _topic = d.read_nullable_string().unwrap();
            let _parts = d.read_i32().unwrap();
        }
        let _partition = d.read_i32().unwrap();
        assert_eq!(
            d.read_i16().unwrap(),
            ERROR_NOT_LEADER_OR_FOLLOWER,
            "Fetch v{version} partition error"
        );
    }
}

/// Exercises the optional Fetch fields (`forgotten_topics`, `rack_id`) that
/// `fetch_stub_response_returns_retriable_not_leader`'s fixture-derived bodies leave empty:
/// v9 legacy encoding with a populated forgotten-topics list, and v12 flexible encoding adding a
/// rack id (introduced at v11) on top of that. Both must decode and reach the same stub outcome
/// as an empty-topics request.
#[tokio::test]
async fn fetch_decodes_request_with_forgotten_topics_and_rack_id() {
    for (version, rack_id) in [(9i16, None), (12i16, Some("rack-a"))] {
        let body =
            wire::build_fetch_request_with_sections(version, "orders", 2, Some("stale"), rack_id);
        let resp = handle_request(API_KEY_FETCH, version, body, &default_broker())
            .await
            .expect_response("test request has acks != 0 and expects a response");
        let flexible = version >= 12;
        let mut d = Decoder::new(resp);
        let _throttle = d.read_i32().unwrap();
        assert_eq!(d.read_i16().unwrap(), ERROR_NONE, "Fetch v{version}");
        let _session = d.read_i32().unwrap();
        if flexible {
            let _topics = d.read_varint().unwrap();
            let _topic = d.read_compact_nullable_string().unwrap();
            let _parts = d.read_varint().unwrap();
        } else {
            let _topics = d.read_i32().unwrap();
            let _topic = d.read_nullable_string().unwrap();
            let _parts = d.read_i32().unwrap();
        }
        let _partition = d.read_i32().unwrap();
        assert_eq!(
            d.read_i16().unwrap(),
            ERROR_NOT_LEADER_OR_FOLLOWER,
            "Fetch v{version} partition error"
        );
    }
}

#[tokio::test]
async fn list_offsets_stub_response_returns_retriable_not_leader() {
    for version in 1i16..=7 {
        let Some(body) = load_fixture_body_or_skip(2, "ListOffsets", version) else {
            continue;
        };
        let resp = handle_request(API_KEY_LIST_OFFSETS, version, body, &default_broker())
            .await
            .expect_response("test request has acks != 0 and expects a response");
        let flexible = version >= 6;
        let mut d = Decoder::new(resp);
        if version >= 2 {
            let _throttle = d.read_i32().unwrap();
        }
        if flexible {
            let _topics = d.read_varint().unwrap();
            let _topic = d.read_compact_nullable_string().unwrap();
            let _parts = d.read_varint().unwrap();
        } else {
            let _topics = d.read_i32().unwrap();
            let _topic = d.read_nullable_string().unwrap();
            let _parts = d.read_i32().unwrap();
        }
        let _partition = d.read_i32().unwrap();
        assert_eq!(
            d.read_i16().unwrap(),
            ERROR_NOT_LEADER_OR_FOLLOWER,
            "ListOffsets v{version}"
        );
    }
}

/// `list_offsets_stub_response_returns_retriable_not_leader` above is fixture-driven; this
/// exercises `encode_list_offsets_response`'s per-partition echo loop with a hand-built request
/// carrying a real (non-empty) topic/partition, independent of any `.bin` fixture.
#[tokio::test]
async fn list_offsets_decodes_request_with_real_topic_and_partition() {
    let body = wire::build_list_offsets_branch_request(6, "orders", 2);
    let resp = handle_request(API_KEY_LIST_OFFSETS, 6, body, &default_broker())
        .await
        .expect_response("test request has acks != 0 and expects a response");
    let mut d = Decoder::new(resp);
    let _throttle = d.read_i32().unwrap();
    let topics_plus_one = d.read_varint().unwrap();
    assert_eq!(topics_plus_one, 2, "one topic"); // N+1
    assert_eq!(
        d.read_compact_nullable_string().unwrap(),
        Some("orders".to_string()),
        "topic name must echo the request"
    );
    let parts_plus_one = d.read_varint().unwrap();
    assert_eq!(parts_plus_one, 2, "one partition"); // N+1
    assert_eq!(
        d.read_i32().unwrap(),
        2,
        "partition_index must echo the requested partition"
    );
    assert_eq!(d.read_i16().unwrap(), ERROR_NOT_LEADER_OR_FOLLOWER);
}

// ── Metadata regression - all supported versions, broker advertise, topic counts ──

/// Topic name assigned to slot `i` by [`metadata_request_legacy`] / [`metadata_request_flexible`].
fn synthetic_topic_name(i: i32) -> String {
    format!("topic-{i}")
}

fn metadata_request_legacy(version: i16, topic_count: i32) -> Bytes {
    let names: Vec<String> = (0..topic_count).map(synthetic_topic_name).collect();
    let refs: Vec<&str> = names.iter().map(String::as_str).collect();
    build_metadata_legacy_request_for_version(version, &refs)
}

fn metadata_request_flexible(topic_count: usize) -> Bytes {
    let names: Vec<String> = (0..topic_count)
        .map(|i| synthetic_topic_name(i32::try_from(i).unwrap()))
        .collect();
    let refs: Vec<&str> = names.iter().map(String::as_str).collect();
    build_metadata_flexible_request(&refs)
}

fn read_broker_legacy(d: &mut Decoder) -> (String, i32) {
    let count = d.read_i32().unwrap();
    assert_eq!(count, 1);
    let _node = d.read_i32().unwrap();
    let host = d.read_nullable_string().unwrap().unwrap();
    let port = d.read_i32().unwrap();
    (host, port)
}

fn read_broker_flexible(d: &mut Decoder) -> (String, i32) {
    let count_plus_one = d.read_varint().unwrap();
    assert_eq!(count_plus_one, 2); // one broker
    let _node = d.read_i32().unwrap();
    let host = d.read_compact_nullable_string().unwrap().unwrap();
    let port = d.read_i32().unwrap();
    let _rack = d.read_compact_nullable_string().unwrap();
    d.read_tagged_fields().unwrap();
    (host, port)
}

#[tokio::test]
async fn metadata_corrupt_partial_body_closes_connection() {
    assert!(
        handle_request(
            API_KEY_METADATA,
            0,
            Bytes::from_static(&[0x00, 0x00]),
            &default_broker(),
        )
        .await
        .is_close(),
        "truncated Metadata body must close; there is no top-level error field"
    );
}

#[tokio::test]
async fn metadata_v0_empty_topics_stub_broker() {
    let body = handle_request(
        API_KEY_METADATA,
        0,
        metadata_request_legacy(0, 0),
        &default_broker(),
    )
    .await
    .expect_response("test request has acks != 0 and expects a response");
    let mut d = Decoder::new(body);
    let (host, port) = read_broker_legacy(&mut d);
    assert_eq!(host, "127.0.0.1");
    assert_eq!(port, 9093);
    assert_eq!(d.read_i32().unwrap(), 0);
    assert_eq!(
        d.remaining(),
        0,
        "empty request must produce no trailing bytes"
    );
}

#[tokio::test]
async fn metadata_v0_three_topics_each_unknown() {
    let body = handle_request(
        API_KEY_METADATA,
        0,
        metadata_request_legacy(0, 3),
        &default_broker(),
    )
    .await
    .expect_response("test request has acks != 0 and expects a response");
    let mut d = Decoder::new(body);
    let _ = read_broker_legacy(&mut d);
    assert_eq!(d.read_i32().unwrap(), 3);
    for i in 0..3 {
        assert_eq!(d.read_i16().unwrap(), ERROR_UNKNOWN_TOPIC_OR_PARTITION);
        assert_eq!(
            d.read_nullable_string().unwrap().unwrap(),
            synthetic_topic_name(i)
        );
        assert_eq!(d.read_i32().unwrap(), 0);
    }
}

#[tokio::test]
async fn metadata_v1_includes_controller_id() {
    let body = handle_request(
        API_KEY_METADATA,
        1,
        metadata_request_legacy(1, 0),
        &default_broker(),
    )
    .await
    .expect_response("test request has acks != 0 and expects a response");
    let mut d = Decoder::new(body);
    // Metadata v1 has no throttle_time_ms (added in v3).
    let _ = read_broker_legacy(&mut d);
    let _rack = d.read_nullable_string().unwrap();
    let controller = d.read_i32().unwrap();
    assert_eq!(controller, 1);
}

#[tokio::test]
async fn metadata_v2_includes_cluster_id_field() {
    let body = handle_request(
        API_KEY_METADATA,
        2,
        metadata_request_legacy(2, 0),
        &default_broker(),
    )
    .await
    .expect_response("test request has acks != 0 and expects a response");
    let mut d = Decoder::new(body);
    let _ = read_broker_legacy(&mut d);
    let _rack = d.read_nullable_string().unwrap();
    let _cluster_id = d.read_nullable_string().unwrap();
    let _controller = d.read_i32().unwrap();
    assert_eq!(d.read_i32().unwrap(), 0);
}

/// The stub gateway reports the id its state holds, from v2, where the field begins.
#[tokio::test]
async fn metadata_without_a_bridge_reports_the_gateway_cluster_id_from_v2() {
    let cluster_id = ClusterId::random();
    let state = GatewayState::stub(8 * 1024 * 1024).with_cluster_id(cluster_id.clone());
    for version in 0i16..=9 {
        let request = if version >= 9 {
            metadata_request_flexible(0)
        } else {
            metadata_request_legacy(version, 0)
        };
        let mut body = handle_request_bounded(&state, API_KEY_METADATA, version, request)
            .await
            .expect_response("Metadata always answers");
        let response = MetadataResponse::decode(&mut body, version).expect("a Metadata response");
        let expected = (version >= 2).then_some(cluster_id.as_str());
        assert_eq!(response.cluster_id.as_deref(), expected, "v{version}");
    }
}

#[tokio::test]
async fn metadata_all_legacy_versions_produce_valid_response() {
    for version in 0i16..=8 {
        let body = handle_request(
            API_KEY_METADATA,
            version,
            metadata_request_legacy(version, 1),
            &default_broker(),
        )
        .await
        .expect_response("test request has acks != 0 and expects a response");
        let mut d = Decoder::new(body);
        if version >= 3 {
            let _throttle = d.read_i32().unwrap();
        }
        let _ = read_broker_legacy(&mut d);
        if version >= 1 {
            let _rack = d.read_nullable_string().unwrap();
        }
        if version >= 2 {
            let _cluster = d.read_nullable_string().unwrap();
        }
        if version >= 1 {
            let _controller = d.read_i32().unwrap();
        }
        assert_eq!(d.read_i32().unwrap(), 1);
        assert_eq!(d.read_i16().unwrap(), ERROR_UNKNOWN_TOPIC_OR_PARTITION);
    }
}

#[tokio::test]
async fn metadata_v9_flexible_encoding() {
    let body = handle_request(
        API_KEY_METADATA,
        9,
        metadata_request_flexible(2),
        &default_broker(),
    )
    .await
    .expect_response("test request has acks != 0 and expects a response");
    let mut d = Decoder::new(body);
    let _throttle = d.read_i32().unwrap();
    let (host, port) = read_broker_flexible(&mut d);
    assert_eq!(host, "127.0.0.1");
    assert_eq!(port, 9093);
    let _cluster = d.read_compact_nullable_string().unwrap();
    let controller = d.read_i32().unwrap();
    assert_eq!(controller, 1);

    let topics_plus_one = d.read_varint().unwrap();
    assert_eq!(topics_plus_one, 3); // 2 topics
    for i in 0..2 {
        assert_eq!(d.read_i16().unwrap(), ERROR_UNKNOWN_TOPIC_OR_PARTITION);
        assert_eq!(
            d.read_compact_nullable_string().unwrap().unwrap(),
            synthetic_topic_name(i)
        );
        let _internal = d.read_bool().unwrap();
        let parts_plus_one = d.read_varint().unwrap();
        assert_eq!(parts_plus_one, 1); // empty partitions
        assert_eq!(d.read_i32().unwrap(), i32::MIN); // topic_authorized_operations (v8+)
        d.read_tagged_fields().unwrap();
    }
    assert_eq!(d.read_i32().unwrap(), i32::MIN); // cluster_authorized_operations (v8+)
    d.read_tagged_fields().unwrap();
    assert_eq!(d.remaining(), 0);
}

#[tokio::test]
async fn metadata_v8_includes_authorized_operations_legacy() {
    let body = handle_request(
        API_KEY_METADATA,
        8,
        metadata_request_legacy(8, 1),
        &default_broker(),
    )
    .await
    .expect_response("test request has acks != 0 and expects a response");
    let mut d = Decoder::new(body);
    let _throttle = d.read_i32().unwrap();
    let _ = read_broker_legacy(&mut d);
    let _rack = d.read_nullable_string().unwrap();
    let _cluster = d.read_nullable_string().unwrap();
    let _controller = d.read_i32().unwrap();
    assert_eq!(d.read_i32().unwrap(), 1);
    let _topic_error = d.read_i16().unwrap();
    let _topic = d.read_nullable_string().unwrap();
    let _internal = d.read_bool().unwrap();
    assert_eq!(d.read_i32().unwrap(), 0); // empty partitions
    assert_eq!(d.read_i32().unwrap(), i32::MIN); // topic_authorized_operations
    assert_eq!(d.read_i32().unwrap(), i32::MIN); // cluster_authorized_operations
    assert_eq!(d.remaining(), 0);
}

#[tokio::test]
async fn create_topics_stub_response_returns_not_controller() {
    for version in 2i16..=5 {
        let Some(body) = load_fixture_body_or_skip(19, "CreateTopics", version) else {
            continue;
        };
        let resp = handle_request(API_KEY_CREATE_TOPICS, version, body, &default_broker())
            .await
            .expect_response("test request has acks != 0 and expects a response");
        let flexible = version >= 5;
        let mut d = Decoder::new(resp);
        if version >= 2 {
            let _throttle = d.read_i32().unwrap();
        }
        if flexible {
            let _topics = d.read_varint().unwrap();
            let _topic = d.read_compact_nullable_string().unwrap();
        } else {
            let _topics = d.read_i32().unwrap();
            let _topic = d.read_nullable_string().unwrap();
        }
        assert_eq!(
            d.read_i16().unwrap(),
            ERROR_NOT_CONTROLLER,
            "CreateTopics v{version}"
        );
    }
}

/// `create_topics_stub_response_returns_not_controller` above is fixture-driven; this exercises
/// `encode_create_topics_response`'s per-topic echo with a hand-built request carrying a real
/// topic, replica assignment, and config entry, independent of any `.bin` fixture.
#[tokio::test]
async fn create_topics_decodes_request_with_real_topic_and_assignment() {
    let body = wire::build_create_topics_request_with_sections(5, "orders");
    let resp = handle_request(API_KEY_CREATE_TOPICS, 5, body, &default_broker())
        .await
        .expect_response("test request has acks != 0 and expects a response");
    let mut d = Decoder::new(resp);
    let _throttle = d.read_i32().unwrap();
    let topics_plus_one = d.read_varint().unwrap();
    assert_eq!(topics_plus_one, 2, "one topic"); // N+1
    assert_eq!(
        d.read_compact_nullable_string().unwrap(),
        Some("orders".to_string()),
        "topic name must echo the request"
    );
    assert_eq!(d.read_i16().unwrap(), ERROR_NOT_CONTROLLER);
}

/// Pins the `flexible = version >= 4` boundary `validate_delete_topics_shape` and
/// `encode_delete_topics_response` both rely on, with a real (non-empty) topic name so the
/// per-topic error code is actually observable in the response - an empty request's response
/// has zero entries, so no error code in it is ever asserted anywhere else. v1 and v3 are
/// legacy; v4 and v5 are flexible (v4 has no `error_message` field, v5 does).
#[tokio::test]
async fn delete_topics_stub_response_returns_not_controller_per_version_shape() {
    for version in [1i16, 3, 4, 5] {
        let body = build_delete_topics_request_with_name(version, "orders");
        let resp = handle_request(API_KEY_DELETE_TOPICS, version, body, &default_broker())
            .await
            .expect_response("test request has acks != 0 and expects a response");
        let flexible = version >= 4;
        let mut d = Decoder::new(resp);
        let _throttle = d.read_i32().unwrap();
        if flexible {
            let responses_plus_one = d.read_varint().unwrap();
            assert_eq!(
                responses_plus_one, 2,
                "DeleteTopics v{version}: one response"
            );
            assert_eq!(
                d.read_compact_nullable_string().unwrap(),
                Some("orders".to_string()),
                "DeleteTopics v{version}: name must echo the request"
            );
        } else {
            let responses = d.read_i32().unwrap();
            assert_eq!(responses, 1, "DeleteTopics v{version}: one response");
            assert_eq!(
                d.read_nullable_string().unwrap(),
                Some("orders".to_string()),
                "DeleteTopics v{version}: name must echo the request"
            );
        }
        assert_eq!(
            d.read_i16().unwrap(),
            ERROR_NOT_CONTROLLER,
            "DeleteTopics v{version}"
        );
    }
}

/// Pins the `flexible = version >= 2` boundary `validate_create_partitions_shape` and the
/// response encoder both rely on, with a real topic so the per-topic error code is observable.
/// v0 and v1 are legacy; v2 and v3 are flexible. `error_message` is encoded at every version.
#[tokio::test]
async fn create_partitions_stub_response_returns_not_controller_per_version_shape() {
    for version in [0i16, 1, 2, 3] {
        let body = build_create_partitions_request(version, "orders", 3);
        let resp = handle_request(API_KEY_CREATE_PARTITIONS, version, body, &default_broker())
            .await
            .expect_response("test request has acks != 0 and expects a response");
        let flexible = version >= 2;
        let mut d = Decoder::new(resp);
        let _throttle = d.read_i32().unwrap();
        if flexible {
            let results_plus_one = d.read_varint().unwrap();
            assert_eq!(
                results_plus_one, 2,
                "CreatePartitions v{version}: one result"
            );
            assert_eq!(
                d.read_compact_nullable_string().unwrap(),
                Some("orders".to_string()),
                "CreatePartitions v{version}: name must echo the request"
            );
        } else {
            let results = d.read_i32().unwrap();
            assert_eq!(results, 1, "CreatePartitions v{version}: one result");
            assert_eq!(
                d.read_nullable_string().unwrap(),
                Some("orders".to_string()),
                "CreatePartitions v{version}: name must echo the request"
            );
        }
        assert_eq!(
            d.read_i16().unwrap(),
            ERROR_NOT_CONTROLLER,
            "CreatePartitions v{version}"
        );
        let error_message = if flexible {
            d.read_compact_nullable_string().unwrap()
        } else {
            d.read_nullable_string().unwrap()
        };
        assert_eq!(error_message, None, "CreatePartitions v{version}");
    }
}

// ── Produce acks=0 with a malformed body closes ──────

#[tokio::test]
async fn produce_acks_zero_malformed_body_closes() {
    // topics array declares 1 element but no topic data follows.
    let body = build_produce_v3_body(0, 1);
    assert!(
        handle_request(API_KEY_PRODUCE, 3, body, &default_broker())
            .await
            .is_close(),
        "handler must close, not answer, when decode fails"
    );
}

#[tokio::test]
async fn produce_acks_zero_stays_silent_on_advertised_but_unsupported_version() {
    // ApiVersions advertises Produce min=0 (KAFKA-18659) while the firewall's real floor is 3
    // (SUPPORTED_RANGES). A spec-compliant client can legitimately send v0-2 with acks=0; the
    // firewall must not run before acks is decoded, or this silence contract breaks for exactly
    // the versions ApiVersions told the client were fine to use.
    for version in 0i16..3 {
        let body = build_produce_legacy_request(version, 0, None, None);
        assert!(
            handle_request(API_KEY_PRODUCE, version, body, &default_broker())
                .await
                .is_no_response(),
            "Produce v{version} acks=0 must stay silent even though the firewall doesn't accept v{version}"
        );
    }
}

// ── Metadata topic name echo (must not hardcode a placeholder topic name) ──

#[tokio::test]
async fn metadata_v1_echoes_requested_topic_name_in_response() {
    let topic = "orders";
    let request = build_metadata_legacy_request(&[topic]);
    let body = handle_request(API_KEY_METADATA, 1, request, &default_broker())
        .await
        .expect_response("test request has acks != 0 and expects a response");
    let mut d = Decoder::new(body);

    // `Decoder::read_metadata_v1_topics` (shared with `server_e2e_tests.rs`) asserts the
    // per-topic error code as it walks the response; the name check below is on top of that.
    let names = d.read_metadata_v1_topics(1, ERROR_UNKNOWN_TOPIC_OR_PARTITION);
    assert_eq!(
        names,
        vec![topic.to_string()],
        "response must echo requested topic name, not a placeholder"
    );
    assert_eq!(d.remaining(), 0);
}

// ── Metadata (spec + SCOPE.md coverage) ─────────────────────────────────────

#[tokio::test]
async fn metadata_v0_empty_topics_returns_zero_length_topic_array() {
    let body = handle_request(
        API_KEY_METADATA,
        0,
        build_metadata_legacy_request(&[]),
        &default_broker(),
    )
    .await
    .expect_response("test request has acks != 0 and expects a response");
    let mut d = Decoder::new(body);
    let _brokers = d.read_i32().unwrap();
    d.read_i32().unwrap();
    d.read_nullable_string().unwrap();
    d.read_i32().unwrap();
    assert_eq!(d.read_i32().unwrap(), 0, "empty request → zero topics");
    assert_eq!(d.remaining(), 0);
}

#[tokio::test]
async fn metadata_v3_includes_throttle_time_ms_before_brokers() {
    let body = handle_request(
        API_KEY_METADATA,
        3,
        build_metadata_legacy_request_for_version(3, &[]),
        &default_broker(),
    )
    .await
    .expect_response("metadata v3 empty topics must succeed");
    let mut d = Decoder::new(body);
    assert_eq!(d.read_i32().unwrap(), 0, "throttle_time_ms");
}

#[tokio::test]
async fn metadata_v9_flexible_empty_topics_returns_zero_topics() {
    let body = handle_request(
        API_KEY_METADATA,
        9,
        build_metadata_flexible_request(&[]),
        &default_broker(),
    )
    .await
    .expect_response("test request has acks != 0 and expects a response");
    let mut d = Decoder::new(body);
    d.read_i32().unwrap(); // throttle
    let broker_count = usize::try_from(d.read_varint().unwrap())
        .unwrap()
        .saturating_sub(1);
    for _ in 0..broker_count {
        d.read_i32().unwrap();
        d.read_compact_nullable_string().unwrap();
        d.read_i32().unwrap();
        d.read_compact_nullable_string().unwrap();
        d.read_tagged_fields().unwrap();
    }
    d.read_compact_nullable_string().unwrap(); // cluster_id
    d.read_i32().unwrap(); // controller_id
    let topic_count = usize::try_from(d.read_varint().unwrap())
        .unwrap()
        .saturating_sub(1);
    assert_eq!(topic_count, 0);
}

#[tokio::test]
async fn metadata_v9_librdkafka_30_byte_all_topics_returns_response() {
    // 8-byte body from librdkafka 2.x Metadata v9 all-topics request:
    // 4-byte unfinalized arraycnt placeholder, then allow_auto=false, inc_cluster=false, inc_topic=false, tags=0.
    let body_bytes = Bytes::from_static(&[0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00]);
    let body = handle_request(API_KEY_METADATA, 9, body_bytes, &default_broker())
        .await
        .expect_response("librdkafka 30-byte Metadata v9 request must return a response");

    let mut d = Decoder::new(body);
    d.read_i32().unwrap(); // throttle
    let broker_count = usize::try_from(d.read_varint().unwrap())
        .unwrap()
        .saturating_sub(1);
    assert_eq!(broker_count, 1);
}

#[tokio::test]
async fn metadata_v9_flexible_echoes_each_requested_topic_name() {
    let topics = ["orders", "payments", "inventory"];
    let body = handle_request(
        API_KEY_METADATA,
        9,
        build_metadata_flexible_request(&topics),
        &default_broker(),
    )
    .await
    .expect_response("test request has acks != 0 and expects a response");

    let mut d = Decoder::new(body);
    d.read_i32().unwrap();
    let broker_count = usize::try_from(d.read_varint().unwrap())
        .unwrap()
        .saturating_sub(1);
    for _ in 0..broker_count {
        d.read_i32().unwrap();
        d.read_compact_nullable_string().unwrap();
        d.read_i32().unwrap();
        d.read_compact_nullable_string().unwrap();
        d.read_tagged_fields().unwrap();
    }
    d.read_compact_nullable_string().unwrap();
    d.read_i32().unwrap();

    let topic_count = usize::try_from(d.read_varint().unwrap())
        .unwrap()
        .saturating_sub(1);
    assert_eq!(topic_count, topics.len());

    let mut names = Vec::new();
    for _ in 0..topic_count {
        assert_eq!(
            d.read_i16().unwrap(),
            ERROR_UNKNOWN_TOPIC_OR_PARTITION,
            "stub gateway returns unknown topic error per topic"
        );
        names.push(
            d.read_compact_nullable_string()
                .unwrap()
                .expect("topic name"),
        );
        d.read_bool().unwrap();
        assert_eq!(
            usize::try_from(d.read_varint().unwrap())
                .unwrap()
                .saturating_sub(1),
            0,
            "empty partitions array"
        );
        d.read_i32().unwrap(); // topic_authorized_operations (v8+)
        d.read_tagged_fields().unwrap();
    }

    assert_eq!(
        names,
        topics
            .iter()
            .map(|topic| (*topic).to_string())
            .collect::<Vec<_>>(),
        "metadata must echo requested topic names for client matching"
    );
}

#[tokio::test]
async fn metadata_v1_legacy_multiple_topics_echo_names() {
    let topics = ["alpha", "beta"];
    let body = handle_request(
        API_KEY_METADATA,
        1,
        build_metadata_legacy_request(&topics),
        &default_broker(),
    )
    .await
    .expect_response("test request has acks != 0 and expects a response");

    let mut d = Decoder::new(body);
    d.read_i32().unwrap();
    d.read_i32().unwrap();
    d.read_nullable_string().unwrap();
    d.read_i32().unwrap();
    d.read_nullable_string().unwrap();
    d.read_i32().unwrap();
    assert_eq!(d.read_i32().unwrap(), 2);

    for expected in topics {
        assert_eq!(d.read_i16().unwrap(), ERROR_UNKNOWN_TOPIC_OR_PARTITION);
        assert_eq!(
            d.read_nullable_string().unwrap().as_deref(),
            Some(expected),
            "metadata v1 must echo {expected}"
        );
        d.read_bool().unwrap();
        assert_eq!(d.read_i32().unwrap(), 0);
    }
}

// `metadata_v9_flexible_echoes_each_requested_topic_name` above already sends a 3-topic v9
// request through this exact decode path and asserts response topic_count == request topic
// count, plus per-topic name/error-code/partition-count - a strict superset of what a
// response-slot-count-only test here would add.

// ── DescribeLogDirs ─────────────────────────────────────────────────────────

/// Decodes a `DescribeLogDirs` response body at `version`, up to v4.
fn decode_log_dirs(mut body: Bytes, version: i16) -> DescribeLogDirsResponse {
    DescribeLogDirsResponse::decode(&mut body, version)
        .unwrap_or_else(|error| panic!("v{version} decodes: {error}"))
}

fn describe_log_dirs_request(version: i16) -> Bytes {
    // v5 has the v4 request layout, and `kafka-protocol` 0.18 encodes up to v4.
    iggy_kafka_wire::codec::encode_message(
        &DescribeLogDirsRequest::default().with_topics(None),
        version.min(describe_log_dirs::CODEC_MAX_VERSION),
        16,
    )
    .expect("the request encodes")
}

/// Without a bridge the gateway holds no partition, and answers its one log directory empty.
#[tokio::test]
async fn describe_log_dirs_without_a_bridge_answers_one_empty_log_dir_at_every_version() {
    for version in 1..=4 {
        let body = handle_request(
            API_KEY_DESCRIBE_LOG_DIRS,
            version,
            describe_log_dirs_request(version),
            &default_broker(),
        )
        .await
        .expect_response("DescribeLogDirs answers");
        let response = decode_log_dirs(body, version);
        assert_eq!(response.error_code, ERROR_NONE, "v{version}");
        assert_eq!(response.results.len(), 1, "v{version}");
        assert_eq!(response.results[0].error_code, ERROR_NONE);
        assert_eq!(response.results[0].log_dir.as_str(), "/iggy");
        assert_eq!(response.results[0].topics, Vec::new());
    }
    let body = handle_request(
        API_KEY_DESCRIBE_LOG_DIRS,
        5,
        describe_log_dirs_request(5),
        &default_broker(),
    )
    .await
    .expect_response("DescribeLogDirs v5 answers");
    assert_eq!(
        describe_log_dirs::v5_error_codes(&body).expect("a v5 body walks"),
        vec![ERROR_NONE, ERROR_NONE]
    );
}

/// v0 predates the schema `kafka-protocol` knows, and v6 is past the firewall: both close.
#[tokio::test]
async fn describe_log_dirs_outside_v1_to_v5_closes() {
    for version in [0, 6] {
        let outcome = handle_request(
            API_KEY_DESCRIBE_LOG_DIRS,
            version,
            describe_log_dirs_request(4),
            &default_broker(),
        )
        .await;
        assert!(outcome.is_close(), "v{version} must close");
    }
}

#[tokio::test]
async fn describe_log_dirs_with_a_malformed_body_answers_invalid_request_from_v3() {
    let body = handle_request(
        API_KEY_DESCRIBE_LOG_DIRS,
        4,
        Bytes::from_static(&[0x05]),
        &default_broker(),
    )
    .await
    .expect_response("a malformed DescribeLogDirs answers");
    let response = decode_log_dirs(body, 4);
    assert_eq!(response.error_code, ERROR_INVALID_REQUEST);
    assert_eq!(response.results, Vec::new());
}

/// Kafka asks for `DESCRIBE` on the cluster: Iggy's `read_servers`. A principal without it gets
/// no log directories, and from v3 `CLUSTER_AUTHORIZATION_FAILED`.
#[tokio::test]
async fn describe_log_dirs_without_read_servers_answers_cluster_authorization_failed() {
    let state = GatewayState::stub(8 * 1024 * 1024);
    let connection = ConnectionState::for_listener(default_broker(), false, false);
    let mut principal = AuthenticatedPrincipal::anonymous();
    principal.username = "reader".to_string();
    for (version, expected) in [(1, ERROR_NONE), (3, ERROR_CLUSTER_AUTHORIZATION_FAILED)] {
        let body = handle_connection_request(
            &state,
            &connection,
            Some(&principal),
            API_KEY_DESCRIBE_LOG_DIRS,
            version,
            describe_log_dirs_request(version),
        )
        .await
        .expect_response("DescribeLogDirs answers");
        let response = decode_log_dirs(body, version);
        assert_eq!(response.error_code, expected, "v{version}");
        assert_eq!(response.results, Vec::new(), "v{version}");
    }

    principal.permissions.read_servers = true;
    let body = handle_connection_request(
        &state,
        &connection,
        Some(&principal),
        API_KEY_DESCRIBE_LOG_DIRS,
        3,
        describe_log_dirs_request(3),
    )
    .await
    .expect_response("DescribeLogDirs answers");
    let response = decode_log_dirs(body, 3);
    assert_eq!(response.error_code, ERROR_NONE);
    assert_eq!(response.results.len(), 1);
}
