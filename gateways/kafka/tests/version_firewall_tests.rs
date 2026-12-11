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

//! Version negotiation firewall - boundary tests for every scoped API key.
#![expect(
    clippy::expect_used,
    clippy::let_underscore_must_use,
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
#[path = "common/server.rs"]
mod server;
#[path = "common/tcp.rs"]
mod tcp;
#[path = "common/wire.rs"]
mod wire;

use std::time::Duration;

use bytes::Bytes;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

use iggy_gateway_kafka::protocol::api::{
    API_KEY_ALTER_CONFIGS, API_KEY_API_VERSIONS, API_KEY_CREATE_PARTITIONS, API_KEY_CREATE_TOPICS,
    API_KEY_DELETE_GROUPS, API_KEY_DELETE_TOPICS, API_KEY_DESCRIBE_CONFIGS,
    API_KEY_DESCRIBE_GROUPS, API_KEY_FETCH, API_KEY_FIND_COORDINATOR, API_KEY_HEARTBEAT,
    API_KEY_INCREMENTAL_ALTER_CONFIGS, API_KEY_INIT_PRODUCER_ID, API_KEY_JOIN_GROUP,
    API_KEY_LEAVE_GROUP, API_KEY_LIST_GROUPS, API_KEY_LIST_OFFSETS, API_KEY_METADATA,
    API_KEY_OFFSET_COMMIT, API_KEY_OFFSET_DELETE, API_KEY_OFFSET_FETCH, API_KEY_PRODUCE,
    API_KEY_SYNC_GROUP, ERROR_INVALID_REQUEST, ERROR_NONE, ERROR_UNSUPPORTED_VERSION,
    advertised_min_version, handle_request, is_supported_version, supported_api_ranges,
};

use codec::Decoder;
use fixtures::load_fixture_body_or_skip;
use scope::{SCOPED_API_KEYS, default_broker};
use server::spawn_test_server;
use tcp::{
    ByteRead, build_list_offsets_v0_request_with_topic_t, build_metadata_legacy_request,
    build_produce_flexible_body, build_produce_v2_body, build_produce_v3_body, build_request_frame,
    parse_response_payload, read_byte_with_timeout, round_trip,
};
use wire::{
    JoinGroupParams, OUT_OF_SCOPE_API_KEYS, SyncGroupParams, build_alter_configs_empty_request,
    build_api_versions_flexible_request, build_api_versions_v5_request,
    build_create_partitions_empty_request, build_create_topics_empty_request,
    build_delete_groups_request, build_delete_topics_empty_request,
    build_describe_configs_empty_request, build_describe_groups_request,
    build_fetch_empty_topics_request, build_find_coordinator_request, build_heartbeat_request,
    build_incremental_alter_configs_empty_request, build_init_producer_id_request,
    build_join_group_request, build_leave_group_request, build_list_groups_request,
    build_list_offsets_request, build_metadata_all_topics_flexible,
    build_metadata_all_topics_legacy, build_metadata_flexible_request_v10,
    build_offset_commit_request, build_offset_delete_request, build_offset_fetch_request,
    build_sync_group_request,
};

#[test]
fn supported_ranges_table_has_twenty_five_entries() {
    assert_eq!(supported_api_ranges().len(), 25);
}

#[test]
fn is_supported_version_matches_scope_table() {
    for &(api_key, _, min_ver, max_ver) in SCOPED_API_KEYS {
        assert!(
            !is_supported_version(api_key, min_ver - 1),
            "key {api_key} must reject v{}",
            min_ver - 1
        );
        assert!(
            is_supported_version(api_key, min_ver),
            "key {api_key} must accept min v{min_ver}"
        );
        assert!(
            is_supported_version(api_key, max_ver),
            "key {api_key} must accept max v{max_ver}"
        );
        assert!(
            !is_supported_version(api_key, max_ver + 1),
            "key {api_key} must reject v{}",
            max_ver + 1
        );
    }
}

/// Checked against `SCOPED_API_KEYS` - a hand-maintained table mirroring `SCOPE.md`'s published
/// contract, not `supported_api_ranges()` (the function under test). Comparing the wire response
/// against `supported_api_ranges()` would only prove the encoder faithfully serializes whatever
/// `SUPPORTED_RANGES` happens to hold today, even if that table itself regressed. The one
/// deliberate min-version override (Produce advertises 0, not its real firewall floor of 3, per
/// KIP-511 compatibility) is hardcoded here rather than obtained by calling
/// `advertised_min_version` - the same reasoning applies to it as the function under test.
///
/// The wire rows are `supported_api_ranges()` sorted by `api_key` (`api_versions.rs`).
/// `SCOPED_API_KEYS` is already in that ascending order, and this test reads the response
/// in that order (Produce, Fetch, `ListOffsets`, Metadata, `OffsetCommit`, `OffsetFetch`,
/// `FindCoordinator`, `JoinGroup`, Heartbeat, `LeaveGroup`, `SyncGroup`, `DescribeGroups`,
/// `ListGroups`, `ApiVersions`, `CreateTopics`, `DeleteTopics`, `InitProducerId`,
/// `DescribeConfigs`, `AlterConfigs`, `DescribeLogDirs`, `CreatePartitions`, `DeleteGroups`,
/// `IncrementalAlterConfigs`, `OffsetDelete`, `DescribeCluster`).
/// `supported_ranges_table_has_twenty_five_entries` and `is_supported_version_matches_scope_table`
/// pin that both tables cover the same keys.
#[tokio::test]
async fn apiversions_advertises_exact_supported_ranges_v1() {
    let body = handle_request(API_KEY_API_VERSIONS, 1, Bytes::new(), &default_broker())
        .await
        .expect_response("test request has acks != 0 and expects a response");
    let mut d = Decoder::new(body);
    assert_eq!(d.read_i16().unwrap(), 0);
    let count = usize::try_from(d.read_i32().unwrap()).expect("api count fits usize");
    assert_eq!(count, SCOPED_API_KEYS.len());

    for &(api_key, name, min_ver, max_ver) in SCOPED_API_KEYS {
        let key = d.read_i16().unwrap();
        let min = d.read_i16().unwrap();
        let max = d.read_i16().unwrap();
        assert_eq!(key, api_key, "{name}");
        let expected_min = if api_key == API_KEY_PRODUCE {
            0
        } else {
            min_ver
        };
        assert_eq!(min, expected_min, "{name} advertised min");
        assert_eq!(max, max_ver, "{name} advertised max");
    }
    assert_eq!(d.read_i32().unwrap(), 0); // throttle
    assert_eq!(d.remaining(), 0);
}

/// See `apiversions_advertises_exact_supported_ranges_v1` for why this checks against
/// `SCOPED_API_KEYS`, not `supported_api_ranges()`.
#[tokio::test]
async fn apiversions_advertises_exact_supported_ranges_v3_flexible() {
    let body = handle_request(
        API_KEY_API_VERSIONS,
        3,
        build_api_versions_flexible_request("iggy-test", "0.1.0"),
        &default_broker(),
    )
    .await
    .expect_response("test request has acks != 0 and expects a response");
    let mut d = Decoder::new(body);
    assert_eq!(d.read_i16().unwrap(), 0);
    let count = usize::try_from(d.read_varint().unwrap() - 1).expect("api count fits usize");
    assert_eq!(count, SCOPED_API_KEYS.len());

    for &(api_key, name, min_ver, max_ver) in SCOPED_API_KEYS {
        let key = d.read_i16().unwrap();
        let min = d.read_i16().unwrap();
        let max = d.read_i16().unwrap();
        d.read_tagged_fields().unwrap();
        assert_eq!(key, api_key, "{name}");
        let expected_min = if api_key == API_KEY_PRODUCE {
            0
        } else {
            min_ver
        };
        assert_eq!(min, expected_min, "{name} advertised min");
        assert_eq!(max, max_ver, "{name} advertised max");
    }
    assert_eq!(d.read_i32().unwrap(), 0);
    d.read_tagged_fields().unwrap();
    assert_eq!(d.remaining(), 0);
}

// Produce-advertises-min-zero-but-firewall-stays-three coverage lives in
// `produce_advertises_min_zero_but_firewall_rejects_below_v3` below - checked against
// `SCOPED_API_KEYS` (independent of `supported_api_ranges()`, the function under test) plus the
// acks=0/acks!=0 behavioral split this shorter version never covered.

#[tokio::test]
async fn apiversions_all_versions_return_success() {
    for version in 0i16..=5 {
        let request = api_versions_body(version);
        let body = handle_request(API_KEY_API_VERSIONS, version, request, &default_broker())
            .await
            .expect_response("test request has acks != 0 and expects a response");
        let mut d = Decoder::new(body);
        assert_eq!(d.read_i16().unwrap(), 0, "ApiVersions v{version}");
    }
}

/// The body a client sends at `version`. From v5, it names no broker, as on a connection to a
/// bootstrap server.
fn api_versions_body(version: i16) -> Bytes {
    if version >= 5 {
        build_api_versions_v5_request(None, -1)
    } else if version >= 3 {
        build_api_versions_flexible_request("iggy-test", "0.1.0")
    } else {
        Bytes::new()
    }
}

#[tokio::test]
async fn apiversions_out_of_range_returns_unsupported_in_body() {
    let body = handle_request(API_KEY_API_VERSIONS, 99, Bytes::new(), &default_broker())
        .await
        .expect_response("test request has acks != 0 and expects a response");
    let mut d = Decoder::new(body);
    assert_eq!(d.read_i16().unwrap(), ERROR_UNSUPPORTED_VERSION);
}

fn metadata_request_one_topic() -> Bytes {
    build_metadata_legacy_request(&["test-topic"])
}

#[tokio::test]
async fn metadata_below_min_version_closes_connection() {
    assert!(
        handle_request(
            API_KEY_METADATA,
            -1,
            metadata_request_one_topic(),
            &default_broker(),
        )
        .await
        .is_close(),
        "Metadata below supported min must close rather than return a clamped body"
    );
}

#[tokio::test]
async fn metadata_above_max_version_closes_connection() {
    // v10 request uses flexible encoding; a clamped v9 reply would not survive client parsing.
    assert!(
        handle_request(
            API_KEY_METADATA,
            10,
            build_metadata_flexible_request_v10(&["test-topic"]),
            &default_broker(),
        )
        .await
        .is_close(),
        "Metadata above supported max must close rather than return a clamped body"
    );
}

#[tokio::test]
async fn e2e_metadata_above_max_version_closes_tcp_connection() {
    let (addr, _shutdown) = spawn_test_server().await;
    let mut stream = TcpStream::connect(addr).await.expect("connect");

    let body = build_metadata_flexible_request_v10(&["orders"]);
    let frame = build_request_frame(API_KEY_METADATA, 10, 44, Some("n9-test"), &body);
    stream.write_all(&frame).await.expect("write metadata v10");

    assert_eq!(
        read_byte_with_timeout(&mut stream, Duration::from_secs(2)).await,
        ByteRead::Closed,
        "unsupported Metadata version must close the connection"
    );
}

#[tokio::test]
async fn produce_below_min_version_with_nonzero_acks_closes_connection() {
    // Produce v2 is below both the firewall min (3) and `kafka_protocol`'s schema floor (3-13)
    // - no encodable response exists at this version, so a client expecting a reply (acks != 0)
    // gets a close instead of the pre-migration downgraded error response. acks=0 still keeps
    // the connection open - see `produce_advertises_min_zero_but_firewall_rejects_below_v3` and
    // `api::handle_produce_request`'s hand-peeked acks path.
    let body = handle_request(
        API_KEY_PRODUCE,
        2,
        build_produce_v2_body(1, 0),
        &default_broker(),
    )
    .await;
    assert!(
        body.is_close(),
        "Produce v2 with acks != 0 has no encodable response shape and must close"
    );
}

#[tokio::test]
async fn fetch_below_min_version_closes_connection() {
    // Fetch v3 is below both the firewall min (4) and `kafka_protocol`'s schema floor (4-18) -
    // no encodable response exists at this version, so this closes instead of the
    // pre-migration downgraded error response.
    assert!(
        handle_request(API_KEY_FETCH, 3, Bytes::new(), &default_broker())
            .await
            .is_close(),
        "Fetch v3 has no encodable response shape and must close"
    );
}

#[tokio::test]
async fn fetch_unsupported_version_above_max_closes_connection() {
    // Fetch v13+ response shape differs from the v12 encoder; a clamped body is unparsable.
    assert!(
        handle_request(API_KEY_FETCH, 13, Bytes::new(), &default_broker())
            .await
            .is_close(),
        "Fetch above encoder max must close rather than return a clamped body"
    );
}

#[tokio::test]
async fn produce_unsupported_version_above_max_closes_connection() {
    assert!(
        handle_request(API_KEY_PRODUCE, 13, Bytes::new(), &default_broker())
            .await
            .is_close(),
        "Produce above encoder max must close rather than return a clamped body"
    );
}

#[tokio::test]
async fn create_topics_unsupported_version_above_max_closes_connection() {
    assert!(
        handle_request(API_KEY_CREATE_TOPICS, 7, Bytes::new(), &default_broker())
            .await
            .is_close(),
        "CreateTopics above encoder max must close rather than return a clamped body"
    );
}

#[tokio::test]
async fn list_offsets_unsupported_version_above_max_closes_connection() {
    assert!(
        handle_request(API_KEY_LIST_OFFSETS, 8, Bytes::new(), &default_broker())
            .await
            .is_close(),
        "ListOffsets above encoder max must close rather than return a clamped body"
    );
}

#[tokio::test]
async fn list_offsets_v0_closes_connection() {
    // `kafka_protocol` has no encoder for ListOffsets v0's legacy `old_style_offsets` shape (it
    // predates the schema the crate generates from), so a v0 request - already below the
    // firewall's min=1 - now closes instead of getting the pre-migration downgraded response.
    assert!(
        handle_request(API_KEY_LIST_OFFSETS, 0, Bytes::new(), &default_broker())
            .await
            .is_close(),
        "ListOffsets v0 has no encodable response shape and must close"
    );
}

#[tokio::test]
async fn create_topics_below_min_version_closes_connection() {
    // CreateTopics v1 is below both the firewall min (2) and `kafka_protocol`'s schema floor
    // (2-7) - no encodable response exists at this version, so this closes instead of the
    // pre-migration downgraded error response.
    assert!(
        handle_request(API_KEY_CREATE_TOPICS, 1, Bytes::new(), &default_broker())
            .await
            .is_close(),
        "CreateTopics v1 has no encodable response shape and must close"
    );
}

#[tokio::test]
async fn unsupported_api_keys_close_connection() {
    for key in [8, 9, 20, 42, 999] {
        let outcome = handle_request(key, 0, Bytes::new(), &default_broker()).await;
        assert!(
            outcome.is_close(),
            "unknown api_key {key} must close (no parseable response schema)"
        );
    }
}

// Produce/Fetch fixture-driven "supported version returns non-empty response" coverage lives in
// `api_handler_tests.rs::handle_request_succeeds_for_every_supported_version_with_fixture` -
// that generic per-scoped-API loop already exercises the exact same fixtures and version ranges.

#[tokio::test]
async fn corrupt_produce_body_with_acks_closes() {
    // `acks` is unknown after a failed decode, so no reply is safe. Kafka closes too.
    let body = Bytes::from_static(&[
        0xFF, 0xFF, // null transactional_id
        0x00, 0x01, // acks = 1
        0x00, 0x00, 0x00, 0x00, // timeout_ms = 0
        0xFF, 0xFF, 0xFF, // truncated topics count
    ]);
    assert!(
        handle_request(API_KEY_PRODUCE, 3, body, &default_broker())
            .await
            .is_close(),
        "malformed Produce body must close regardless of acks"
    );
}

#[tokio::test]
async fn corrupt_produce_body_before_acks_closes() {
    let body = Bytes::from_static(&[0xFF, 0xFF]); // null transactional_id, then EOF
    let outcome = handle_request(API_KEY_PRODUCE, 3, body, &default_broker()).await;
    assert!(
        outcome.is_close(),
        "produce decode failure before acks must close"
    );
}

#[tokio::test]
async fn corrupt_fetch_body_returns_invalid_request_error() {
    let body = Bytes::from_static(&[0xFF, 0xFF, 0xFF]);
    let resp = handle_request(API_KEY_FETCH, 4, body, &default_broker())
        .await
        .expect_response("test request has acks != 0 and expects a response");
    let mut d = Decoder::new(resp);
    assert_eq!(d.read_i32().unwrap(), 0);
    assert_eq!(d.read_i32().unwrap(), 1);
    assert_eq!(d.read_nullable_string().unwrap(), Some(String::new()));
    assert_eq!(d.read_i32().unwrap(), 1);
    assert_eq!(d.read_i32().unwrap(), 0);
    assert_eq!(d.read_i16().unwrap(), ERROR_INVALID_REQUEST);
}

// ── ListOffsets v0 (no encodable representation in kafka_protocol) ─────────

#[tokio::test]
async fn list_offsets_v0_with_topic_closes_connection() {
    let request_body = build_list_offsets_v0_request_with_topic_t();
    assert!(
        handle_request(API_KEY_LIST_OFFSETS, 0, request_body, &default_broker())
            .await
            .is_close(),
        "ListOffsets v0 has no encodable response shape and must close, even with a well-formed body"
    );
}

// ── Comprehensive scoped-API coverage (correlation id, boundary versions) ──

/// `kafka-message-gen`'s own `API_REGISTRY` floor for each key - the earliest version
/// `ci-wire-fixtures.sh generate` can ever produce a `.bin` fixture for (it asks for every
/// version the tool's registry knows, never a specific one - see the tool's `API_REGISTRY`).
/// `SCOPED_API_KEYS`' firewall floors happen to equal these today, so the only versions ever
/// queried below them are the deliberately out-of-range ones the below-min-version boundary
/// tests construct (`min_ver - 1`) - a fixture for those can never exist, by construction, not
/// because generation failed.
const FIXTURE_GENERATABLE_FLOOR: &[(i16, i16)] = &[
    (API_KEY_PRODUCE, 3),
    (API_KEY_FETCH, 4),
    (API_KEY_LIST_OFFSETS, 1),
];

/// Whether a `.bin` fixture could plausibly exist for `(api_key, version)` - `false` only for
/// the below-floor case above, where `KAFKA_FIXTURES_REQUIRED=1` must not panic on an absence
/// that isn't a broken CI step. Callers still call `load_fixture_body_or_skip` (not a bare
/// `fixture_exists`/`load_fixture_body`) whenever this returns `true`, so a genuinely broken
/// generation step for an in-range version is still caught - see
/// `apiversions_advertises_exact_supported_ranges_v1`'s doc for why `supported_api_ranges()`
/// itself is never the source of truth to compare against; `FIXTURE_GENERATABLE_FLOOR` is
/// independent of it for the same reason.
fn fixture_may_exist(api_key: i16, version: i16) -> bool {
    FIXTURE_GENERATABLE_FLOOR
        .iter()
        .find(|(k, _)| *k == api_key)
        .is_none_or(|(_, floor)| version >= *floor)
}

fn request_body_for_scoped_api(api_key: i16, name: &str, version: i16) -> Bytes {
    match api_key {
        API_KEY_METADATA => {
            if version >= 9 {
                build_metadata_all_topics_flexible(version)
            } else {
                build_metadata_all_topics_legacy(version)
            }
        }
        API_KEY_API_VERSIONS => api_versions_body(version),
        API_KEY_PRODUCE => {
            // `_or_skip` (not bare `load_fixture_body`) so `KAFKA_FIXTURES_REQUIRED=1` panics on
            // a missing in-range fixture instead of this falling through to a synthetic body and
            // CI silently never exercising the real generated fixture. Gated on
            // `fixture_may_exist` first: below `kafka-message-gen`'s own floor, no fixture can
            // ever exist, and treating that absence as a required-fixture failure would turn the
            // below-min-version boundary tests red for a reason that has nothing to do with a
            // broken generation step.
            fixture_may_exist(api_key, version)
                .then(|| load_fixture_body_or_skip(api_key, name, version))
                .flatten()
                .unwrap_or_else(|| {
                    if version >= 9 {
                        build_produce_flexible_body(1, 0)
                    } else if version >= 3 {
                        build_produce_v3_body(1, 0)
                    } else {
                        build_produce_v2_body(1, 0)
                    }
                })
        }
        API_KEY_FETCH => fixture_may_exist(api_key, version)
            .then(|| load_fixture_body_or_skip(api_key, name, version))
            .flatten()
            .unwrap_or_else(|| build_fetch_empty_topics_request(version)),
        API_KEY_LIST_OFFSETS => fixture_may_exist(api_key, version)
            .then(|| load_fixture_body_or_skip(api_key, name, version))
            .flatten()
            .unwrap_or_else(|| build_list_offsets_request(version, "scope-topic", 0)),
        API_KEY_CREATE_TOPICS => build_create_topics_empty_request(version),
        API_KEY_DELETE_TOPICS => build_delete_topics_empty_request(version),
        API_KEY_CREATE_PARTITIONS => build_create_partitions_empty_request(version),
        API_KEY_FIND_COORDINATOR => build_find_coordinator_request(version, &["scope-group"], 0),
        // A member id the coordinator never handed out, so every in-range version answers
        // UNKNOWN_MEMBER_ID immediately instead of creating a group and parking on its join
        // barrier for the initial rebalance delay.
        API_KEY_JOIN_GROUP => build_join_group_request(
            version,
            &JoinGroupParams {
                group_id: "scope-group",
                member_id: "scope-member",
                ..JoinGroupParams::default()
            },
        ),
        API_KEY_HEARTBEAT => build_heartbeat_request(version, "scope-group", 1, "scope-member"),
        API_KEY_LEAVE_GROUP => {
            build_leave_group_request(version, "scope-group", &[("scope-member", None, None)])
        }
        API_KEY_SYNC_GROUP => build_sync_group_request(
            version,
            &SyncGroupParams {
                group_id: "scope-group",
                member_id: "scope-member",
                ..SyncGroupParams::default()
            },
        ),
        API_KEY_INIT_PRODUCER_ID => build_init_producer_id_request(version, None),
        API_KEY_DESCRIBE_GROUPS => build_describe_groups_request(version, &["scope-group"], false),
        API_KEY_LIST_GROUPS => build_list_groups_request(version, &[], &[]),
        API_KEY_DESCRIBE_CONFIGS => build_describe_configs_empty_request(version),
        API_KEY_ALTER_CONFIGS => build_alter_configs_empty_request(version),
        API_KEY_INCREMENTAL_ALTER_CONFIGS => build_incremental_alter_configs_empty_request(version),
        API_KEY_OFFSET_COMMIT => build_offset_commit_request(version, "scope-group", "orders", 0),
        API_KEY_OFFSET_FETCH => build_offset_fetch_request(version, "scope-group", Some("orders")),
        API_KEY_DELETE_GROUPS => build_delete_groups_request(version, &["scope-group"]),
        API_KEY_OFFSET_DELETE => build_offset_delete_request("scope-group", &[("orders", &[0])]),
        _ => Bytes::new(),
    }
}

/// The below-min-version boundary tests query `SCOPED_API_KEYS`' `min_ver - 1` for every scoped
/// key. For Produce/Fetch/ListOffsets that's exactly one below `FIXTURE_GENERATABLE_FLOOR`
/// (firewall floor == fixture floor for these three today) - pins that `fixture_may_exist`
/// correctly says "no" there, not just at arbitrarily chosen values, so `KAFKA_FIXTURES_REQUIRED
/// =1` can't panic on the below-min-version boundary tests.
#[test]
fn fixture_may_exist_false_only_below_generatable_floor() {
    for &(api_key, _, min_ver, _) in SCOPED_API_KEYS {
        if api_key == API_KEY_PRODUCE || api_key == API_KEY_FETCH || api_key == API_KEY_LIST_OFFSETS
        {
            assert!(
                !fixture_may_exist(api_key, min_ver - 1),
                "api_key {api_key} v{} (min_ver - 1) must report no fixture possible",
                min_ver - 1
            );
        }
        assert!(
            fixture_may_exist(api_key, min_ver),
            "api_key {api_key} v{min_ver} (the firewall's own min) must report a fixture is possible"
        );
    }
    // Keys with no `FIXTURE_GENERATABLE_FLOOR` entry (Metadata, ApiVersions, CreateTopics) never
    // gate on this at all - always "may exist" regardless of version.
    assert!(fixture_may_exist(API_KEY_METADATA, -1));
    assert!(fixture_may_exist(API_KEY_CREATE_TOPICS, 0));
}

#[tokio::test]
async fn each_scoped_api_min_version_preserves_correlation_id_e2e() {
    let (addr, _shutdown) = spawn_test_server().await;

    for &(api_key, name, min_ver, _max_ver) in SCOPED_API_KEYS {
        let correlation_id = 10_000 + i32::from(api_key);
        let body = request_body_for_scoped_api(api_key, name, min_ver);
        let (corr, resp_body) = round_trip(addr, api_key, min_ver, correlation_id, &body).await;
        assert_eq!(
            corr, correlation_id,
            "{name} v{min_ver} correlation id must round-trip"
        );
        assert!(
            !resp_body.is_empty(),
            "{name} v{min_ver} must return non-empty body"
        );
    }
}

#[tokio::test]
async fn each_scoped_api_max_version_preserves_correlation_id_e2e() {
    let (addr, _shutdown) = spawn_test_server().await;

    for &(api_key, name, _min_ver, max_ver) in SCOPED_API_KEYS {
        let correlation_id = 20_000 + i32::from(api_key);
        let body = request_body_for_scoped_api(api_key, name, max_ver);
        let (corr, resp_body) = round_trip(addr, api_key, max_ver, correlation_id, &body).await;
        assert_eq!(
            corr, correlation_id,
            "{name} v{max_ver} correlation id must round-trip"
        );
        assert!(
            !resp_body.is_empty(),
            "{name} v{max_ver} must return non-empty body"
        );
    }
}

#[tokio::test]
async fn apiversions_v0_and_v2_e2e_return_success() {
    let (addr, _shutdown) = spawn_test_server().await;

    for version in [0i16, 2] {
        let correlation_id = 300 + i32::from(version);
        let (corr, body) =
            round_trip(addr, API_KEY_API_VERSIONS, version, correlation_id, &[]).await;
        assert_eq!(corr, correlation_id);
        let mut d = Decoder::new(body);
        assert_eq!(
            d.read_i16().unwrap(),
            ERROR_NONE,
            "ApiVersions v{version} must succeed"
        );
    }
}

#[tokio::test]
async fn apiversions_v6_out_of_range_e2e_returns_unsupported() {
    let (addr, _shutdown) = spawn_test_server().await;
    let (corr, body) = round_trip(addr, API_KEY_API_VERSIONS, 6, 350, &[]).await;
    assert_eq!(corr, 350);
    let mut d = Decoder::new(body);
    assert_eq!(
        d.read_i16().unwrap(),
        ERROR_UNSUPPORTED_VERSION,
        "ApiVersions v6 must return UNSUPPORTED_VERSION per KIP-511"
    );
}

// ── Out-of-scope API keys (SCOPE.md unsupported list) ───────────────────────

#[tokio::test]
async fn out_of_scope_api_keys_close_without_panic() {
    for &(api_key, name) in OUT_OF_SCOPE_API_KEYS {
        let outcome = handle_request(api_key, 0, Bytes::new(), &default_broker()).await;
        assert!(outcome.is_close(), "{name} (key {api_key}) must close");
    }
}

// ── Boundary versions keep the TCP session (except Metadata) ───────────────

#[tokio::test]
async fn each_scoped_api_above_max_version_e2e_closes_or_kip511() {
    let (addr, _shutdown) = spawn_test_server().await;
    let mut stream = TcpStream::connect(addr).await.expect("connect");

    for &(api_key, name, _min_ver, max_ver) in SCOPED_API_KEYS {
        let above = max_ver + 1;
        // Produce is decoded before the firewall check, so it needs a body with a readable acks
        // (built for the flexible wire version); the other APIs reject on version pre-decode.
        let body = request_body_for_scoped_api(api_key, name, above);
        let frame = build_request_frame(
            api_key,
            above,
            50_000 + i32::from(api_key),
            Some("scope-test"),
            &body,
        );
        stream
            .write_all(&frame)
            .await
            .unwrap_or_else(|_| panic!("write {name} v{above}"));
        if api_key == API_KEY_API_VERSIONS {
            // KIP-511: ApiVersions above max still answers with a v0 UNSUPPORTED_VERSION body.
            let payload = tcp::read_response_frame(&mut stream, 8 * 1024 * 1024).await;
            assert!(
                !payload.is_empty(),
                "{name} v{above} must still respond on wire"
            );
            continue;
        }
        // Other APIs: encoding at the client's raw version above our encoder max would omit
        // later-version fields, so Close is the honest contract (same as Metadata).
        assert_eq!(
            read_byte_with_timeout(&mut stream, Duration::from_secs(2)).await,
            ByteRead::Closed,
            "{name} v{above} must close the connection"
        );
        stream = TcpStream::connect(addr)
            .await
            .unwrap_or_else(|_| panic!("reconnect after {name} close"));
    }

    let ok = build_request_frame(API_KEY_API_VERSIONS, 1, 89_999, Some("scope-test"), &[]);
    stream.write_all(&ok).await.expect("recovery request");
    let payload = tcp::read_response_frame(&mut stream, 8 * 1024 * 1024).await;
    assert_eq!(
        parse_response_payload(API_KEY_API_VERSIONS, 1, payload).0,
        89_999
    );
}

#[tokio::test]
async fn each_scoped_api_below_min_version_e2e_closes_except_api_versions() {
    // Every scoped API's firewall min was chosen at or above `kafka_protocol`'s own schema
    // floor for that message (Produce 3, Fetch 4, ListOffsets 1's encoder actually starts at 1
    // but the crate's schema floor is 1 too - see below - Metadata 0, CreateTopics 2), so
    // `min_ver - 1` has no encodable response under the crate and closes for every API except
    // ApiVersions, which always answers per KIP-511 regardless of version validity.
    let (addr, _shutdown) = spawn_test_server().await;
    let mut stream = TcpStream::connect(addr).await.expect("connect");

    for &(api_key, name, min_ver, _max_ver) in SCOPED_API_KEYS {
        let below = min_ver - 1;
        let body = request_body_for_scoped_api(api_key, name, below);
        let frame = build_request_frame(
            api_key,
            below,
            40_000 + i32::from(api_key),
            Some("scope-test"),
            &body,
        );
        stream
            .write_all(&frame)
            .await
            .unwrap_or_else(|_| panic!("write {name} v{below}"));

        if api_key == API_KEY_API_VERSIONS {
            let payload = tcp::read_response_frame(&mut stream, 8 * 1024 * 1024).await;
            assert!(
                !payload.is_empty(),
                "ApiVersions v{below} must still respond per KIP-511"
            );
            continue;
        }

        assert_eq!(
            read_byte_with_timeout(&mut stream, Duration::from_secs(2)).await,
            ByteRead::Closed,
            "{name} v{below} has no encodable response shape and must close"
        );
        stream = TcpStream::connect(addr)
            .await
            .unwrap_or_else(|_| panic!("reconnect after {name} close"));
    }

    let ok = build_request_frame(API_KEY_API_VERSIONS, 1, 88_888, Some("scope-test"), &[]);
    stream.write_all(&ok).await.expect("recovery request");
    let payload = tcp::read_response_frame(&mut stream, 8 * 1024 * 1024).await;
    assert_eq!(
        parse_response_payload(API_KEY_API_VERSIONS, 1, payload).0,
        88_888
    );
}

#[tokio::test]
async fn produce_advertises_min_zero_but_firewall_rejects_below_v3() {
    let range = SCOPED_API_KEYS
        .iter()
        .find(|(k, _, _, _)| *k == API_KEY_PRODUCE)
        .expect("produce in scope");
    let (_, _, firewall_min, _) = *range;
    assert_eq!(firewall_min, 3);
    assert_eq!(advertised_min_version(API_KEY_PRODUCE, firewall_min), 0);
    assert!(!is_supported_version(API_KEY_PRODUCE, 0));
    assert!(!is_supported_version(API_KEY_PRODUCE, 2));

    // acks=0 must keep the connection open even though no response is encodable at v2 - the
    // fire-and-forget wire-protocol rule outranks "no parseable response" here.
    assert!(
        handle_request(
            API_KEY_PRODUCE,
            2,
            build_produce_v2_body(0, 0),
            &default_broker(),
        )
        .await
        .is_no_response(),
        "Produce v2 acks=0 must stay silent, not close"
    );

    // acks != 0 has no encodable response at v2 and must close instead.
    assert!(
        handle_request(
            API_KEY_PRODUCE,
            2,
            build_produce_v2_body(1, 0),
            &default_broker(),
        )
        .await
        .is_close(),
        "Produce v2 acks != 0 has no encodable response shape and must close"
    );
}

// ── Unsupported-version e2e paths for remaining scoped APIs ─────────────────

#[tokio::test]
async fn list_offsets_v8_unsupported_e2e_closes_connection() {
    let (addr, _shutdown) = spawn_test_server().await;
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    let frame = build_request_frame(
        API_KEY_LIST_OFFSETS,
        8,
        370,
        Some("scope-test"),
        &[0x00, 0x00, 0x00, 0x00],
    );
    stream.write_all(&frame).await.expect("write");
    assert_eq!(
        read_byte_with_timeout(&mut stream, Duration::from_secs(2)).await,
        ByteRead::Closed,
        "ListOffsets v8 is above the advertised max and must close"
    );
}

#[tokio::test]
async fn create_topics_v1_unsupported_e2e_closes_connection() {
    // CreateTopics v1 is below both the firewall min (2) and `kafka_protocol`'s schema floor
    // (2-7) - no encodable response exists at this version.
    let (addr, _shutdown) = spawn_test_server().await;
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    let frame = build_request_frame(API_KEY_CREATE_TOPICS, 1, 380, Some("scope-test"), &[]);
    stream
        .write_all(&frame)
        .await
        .expect("write create topics v1");
    assert_eq!(
        read_byte_with_timeout(&mut stream, Duration::from_secs(2)).await,
        ByteRead::Closed,
        "CreateTopics v1 has no encodable response shape and must close"
    );
}

// ── Corrupt decode paths for remaining scoped APIs ──────────────────────────

/// v1 (legacy, non-flexible) - the shape `api_handler_tests.rs:216`/`:234`'s structural decodes
/// don't cover (those exercise Fetch v12 and `ListOffsets` v6, both flexible). A version that's
/// `is_supported_version` (v1 is, `ListOffsets`' firewall floor) always decode-fails to
/// `ERROR_INVALID_REQUEST` specifically - never `ERROR_UNSUPPORTED_VERSION`, which
/// `handle_versioned_request` only reaches on the *unsupported-version* branch, not a decode
/// failure - so this is a precise decode, not a scan for either.
#[tokio::test]
async fn corrupt_list_offsets_body_returns_invalid_request_error() {
    let body = Bytes::from_static(&[0xFF, 0xFF, 0xFF]);
    let resp = handle_request(API_KEY_LIST_OFFSETS, 1, body, &default_broker())
        .await
        .expect_response("test request has acks != 0 and expects a response");
    let mut d = Decoder::new(resp);
    // v1 has no throttle_time_ms (added v2+).
    assert_eq!(d.read_i32().unwrap(), 1, "topics len");
    assert_eq!(d.read_nullable_string().unwrap(), Some(String::new()));
    assert_eq!(d.read_i32().unwrap(), 1, "partitions len");
    assert_eq!(d.read_i32().unwrap(), 0, "partition_index");
    assert_eq!(d.read_i16().unwrap(), ERROR_INVALID_REQUEST);
}

/// v2 (legacy, non-flexible) - see `corrupt_list_offsets_body_returns_invalid_request_error`
/// above for why this is a precise decode of `ERROR_INVALID_REQUEST`, not a scan for either code.
#[tokio::test]
async fn corrupt_create_topics_body_returns_invalid_request_error() {
    let body = Bytes::from_static(&[0xFF, 0xFF, 0xFF]);
    let resp = handle_request(API_KEY_CREATE_TOPICS, 2, body, &default_broker())
        .await
        .expect_response("test request has acks != 0 and expects a response");
    let mut d = Decoder::new(resp);
    assert_eq!(d.read_i32().unwrap(), 0, "throttle");
    assert_eq!(d.read_i32().unwrap(), 1, "topics len");
    assert_eq!(d.read_nullable_string().unwrap(), Some(String::new()));
    assert_eq!(d.read_i16().unwrap(), ERROR_INVALID_REQUEST);
}

/// v1 is legacy. A count that stops mid-integer never reaches `kafka_protocol`.
#[tokio::test]
async fn corrupt_describe_configs_truncated_body_returns_invalid_request_error() {
    let body = Bytes::from_static(&[0xFF, 0xFF, 0xFF]);
    let resp = handle_request(API_KEY_DESCRIBE_CONFIGS, 1, body, &default_broker())
        .await
        .expect_response("DescribeConfigs v1 has an encodable error response");
    let mut d = Decoder::new(resp);
    assert_eq!(d.read_i32().unwrap(), 0, "throttle");
    assert_eq!(d.read_i32().unwrap(), 1, "results len");
    assert_eq!(d.read_i16().unwrap(), ERROR_INVALID_REQUEST);
}

/// A resource count past what the remaining frame can hold is rejected by the shape walk. Uses
/// `i32::MAX` (the same boundary `metadata_v0_huge_topics_count_rejected` exercises in
/// `bounds_guard.rs`'s own test module), not a value `kafka_protocol`'s own decode would already
/// choke on first: a small frame declaring `100000` fails before this guard gets credit for
/// catching anything, since the crate's own `Vec::with_capacity` path runs out of bytes to read
/// well before it would allocate that much. `i32::MAX` is the actual amplification class this
/// module exists to stop (see its module doc's `handle_alloc_error` reproduction).
#[tokio::test]
async fn corrupt_describe_configs_overlong_count_returns_invalid_request_error() {
    let body = Bytes::from_static(&[0x7F, 0xFF, 0xFF, 0xFF]);
    let resp = handle_request(API_KEY_DESCRIBE_CONFIGS, 1, body, &default_broker())
        .await
        .expect_response("DescribeConfigs v1 has an encodable error response");
    let mut d = Decoder::new(resp);
    assert_eq!(d.read_i32().unwrap(), 0, "throttle");
    assert_eq!(d.read_i32().unwrap(), 1, "results len");
    assert_eq!(d.read_i16().unwrap(), ERROR_INVALID_REQUEST);
}

/// v0 is legacy. A count that stops mid-integer never reaches `kafka_protocol`.
#[tokio::test]
async fn corrupt_alter_configs_truncated_body_returns_invalid_request_error() {
    let body = Bytes::from_static(&[0xFF, 0xFF, 0xFF]);
    let resp = handle_request(API_KEY_ALTER_CONFIGS, 0, body, &default_broker())
        .await
        .expect_response("AlterConfigs v0 has an encodable error response");
    let mut d = Decoder::new(resp);
    assert_eq!(d.read_i32().unwrap(), 0, "throttle");
    assert_eq!(d.read_i32().unwrap(), 1, "responses len");
    assert_eq!(d.read_i16().unwrap(), ERROR_INVALID_REQUEST);
}

/// A resource count past what the remaining frame can hold is rejected by the shape walk. See
/// `corrupt_describe_configs_overlong_count_returns_invalid_request_error`'s doc for why
/// `i32::MAX`, not a smaller value `kafka_protocol`'s own decode would already fail on.
#[tokio::test]
async fn corrupt_alter_configs_overlong_count_returns_invalid_request_error() {
    let body = Bytes::from_static(&[0x7F, 0xFF, 0xFF, 0xFF]);
    let resp = handle_request(API_KEY_ALTER_CONFIGS, 0, body, &default_broker())
        .await
        .expect_response("AlterConfigs v0 has an encodable error response");
    let mut d = Decoder::new(resp);
    assert_eq!(d.read_i32().unwrap(), 0, "throttle");
    assert_eq!(d.read_i32().unwrap(), 1, "responses len");
    assert_eq!(d.read_i16().unwrap(), ERROR_INVALID_REQUEST);
}

/// v0 is legacy. A count that stops mid-integer never reaches `kafka_protocol`.
#[tokio::test]
async fn corrupt_incremental_alter_configs_truncated_body_returns_invalid_request_error() {
    let body = Bytes::from_static(&[0xFF, 0xFF, 0xFF]);
    let resp = handle_request(
        API_KEY_INCREMENTAL_ALTER_CONFIGS,
        0,
        body,
        &default_broker(),
    )
    .await
    .expect_response("IncrementalAlterConfigs v0 has an encodable error response");
    let mut d = Decoder::new(resp);
    assert_eq!(d.read_i32().unwrap(), 0, "throttle");
    assert_eq!(d.read_i32().unwrap(), 1, "responses len");
    assert_eq!(d.read_i16().unwrap(), ERROR_INVALID_REQUEST);
}

/// v1 is flexible: the error body carries a compact array, and the count that is rejected is a
/// compact varint rather than an `i32`.
#[tokio::test]
async fn corrupt_incremental_alter_configs_overlong_compact_count_returns_invalid_request_error() {
    let body = Bytes::from_static(&[0xFF, 0xFF, 0xFF, 0xFF, 0x0F]);
    let resp = handle_request(
        API_KEY_INCREMENTAL_ALTER_CONFIGS,
        1,
        body,
        &default_broker(),
    )
    .await
    .expect_response("IncrementalAlterConfigs v1 has an encodable error response");
    let mut d = Decoder::new(resp);
    assert_eq!(d.read_i32().unwrap(), 0, "throttle");
    assert_eq!(d.read_varint().unwrap(), 2, "responses len + 1");
    assert_eq!(d.read_i16().unwrap(), ERROR_INVALID_REQUEST);
}
