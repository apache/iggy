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

//! Consumer group coordination: `FindCoordinator`, `JoinGroup`, Heartbeat, `LeaveGroup`,
//! `SyncGroup`, `DescribeGroups`, `ListGroups`.
//!
//! Requests go through `handle_request_bounded` against one shared `GatewayState`, because
//! `handle_request` builds a fresh coordinator per call and no two requests would ever see the
//! same group. Time is paused, so every rebalance and eviction deadline is reached by advancing
//! it rather than by sleeping.
#![expect(
    clippy::expect_used,
    clippy::let_underscore_must_use,
    clippy::let_underscore_untyped,
    clippy::panic,
    clippy::shadow_unrelated,
    clippy::unwrap_used,
    unused_results,
    reason = "test code stops at the first broken assumption, discards the results that it does \
              not assert on and reuses names from one step to the next"
)]

#[path = "common/codec.rs"]
mod codec;
#[path = "common/scope.rs"]
mod scope;
#[path = "common/server.rs"]
mod server;
#[path = "common/tcp.rs"]
mod tcp;
#[path = "common/wire.rs"]
mod wire;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::Bytes;
use kafka_protocol::protocol::StrBytes;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio::time::{Instant, advance, timeout};
use tokio_util::sync::CancellationToken;

use iggy_gateway_kafka::GatewayConfig;
use iggy_gateway_kafka::auth::AuthenticatedPrincipal;
use iggy_gateway_kafka::group::{GroupCoordinator, GroupCoordinatorConfig, SyncRequest};
use iggy_gateway_kafka::protocol::acl::PrincipalPermissions;
use iggy_gateway_kafka::protocol::api::{
    API_KEY_DESCRIBE_GROUPS, API_KEY_FIND_COORDINATOR, API_KEY_HEARTBEAT, API_KEY_JOIN_GROUP,
    API_KEY_LEAVE_GROUP, API_KEY_LIST_GROUPS, API_KEY_SYNC_GROUP, BrokerAdvertise, ConnectionState,
    ERROR_FENCED_INSTANCE_ID, ERROR_GROUP_AUTHORIZATION_FAILED, ERROR_GROUP_ID_NOT_FOUND,
    ERROR_GROUP_MAX_SIZE_REACHED, ERROR_ILLEGAL_GENERATION, ERROR_INCONSISTENT_GROUP_PROTOCOL,
    ERROR_INVALID_GROUP_ID, ERROR_INVALID_REQUEST, ERROR_INVALID_SESSION_TIMEOUT,
    ERROR_MEMBER_ID_REQUIRED, ERROR_NONE, ERROR_REBALANCE_IN_PROGRESS,
    ERROR_TRANSACTIONAL_ID_AUTHORIZATION_FAILED, ERROR_UNKNOWN_MEMBER_ID,
    ERROR_UNKNOWN_SERVER_ERROR, GatewayState, handle_connection_request, handle_request_bounded,
};
use iggy_gateway_kafka::protocol::header::response_header_version;

use codec::Decoder;
use server::spawn_test_server_with_config;
use tcp::{build_request_frame, parse_response_payload, read_response_frame};
use wire::{
    JoinGroupParams, SyncGroupParams, build_describe_groups_request,
    build_find_coordinator_request, build_heartbeat_request, build_join_group_request,
    build_leave_group_request, build_list_groups_request, build_sync_group_request,
};

const GROUP: &str = "orders";
const JOIN_VERSION: i16 = 9;
const SYNC_VERSION: i16 = 5;
const HEARTBEAT_VERSION: i16 = 4;
const LEAVE_VERSION: i16 = 5;
const SESSION_TIMEOUT_MS: i32 = 10_000;
const REBALANCE_TIMEOUT_MS: i32 = 20_000;
/// The `client_id` of every request header that `write_request` sends.
const CLIENT_ID: &str = "consumer-group-test";

// ── Fixtures ────────────────────────────────────────────────────────────────

fn test_state(config: GroupCoordinatorConfig) -> Arc<GatewayState> {
    Arc::new(owned_state(config, 8 * 1024 * 1024))
}

fn owned_state(config: GroupCoordinatorConfig, max_frame_size: usize) -> GatewayState {
    GatewayState::new(
        None,
        max_frame_size,
        0,
        GroupCoordinator::new(config, CancellationToken::new()),
    )
}

fn response_frame_len(api_key: i16, version: i16, body: &Bytes) -> usize {
    let header = if response_header_version(api_key, version) >= 1 {
        5
    } else {
        4
    };
    header + body.len()
}

/// A coordinator that completes a new group's first join immediately, so tests that are not
/// about the initial rebalance delay do not have to step time past it.
fn immediate_config() -> GroupCoordinatorConfig {
    GroupCoordinatorConfig {
        initial_rebalance_delay: Duration::ZERO,
        ..GroupCoordinatorConfig::default()
    }
}

fn join_params<'a>(member_id: &'a str, metadata: &'a [(&'a str, &'a [u8])]) -> JoinGroupParams<'a> {
    JoinGroupParams {
        group_id: GROUP,
        session_timeout_ms: SESSION_TIMEOUT_MS,
        rebalance_timeout_ms: REBALANCE_TIMEOUT_MS,
        member_id,
        protocols: metadata,
        ..JoinGroupParams::default()
    }
}

async fn join(state: &GatewayState, version: i16, params: &JoinGroupParams<'_>) -> JoinResponse {
    let body = build_join_group_request(version, params);
    let response = handle_request_bounded(state, API_KEY_JOIN_GROUP, version, body)
        .await
        .expect_response("JoinGroup must answer");
    JoinResponse::decode(version, response)
}

async fn sync(state: &GatewayState, version: i16, params: &SyncGroupParams<'_>) -> SyncResponse {
    let body = build_sync_group_request(version, params);
    let response = handle_request_bounded(state, API_KEY_SYNC_GROUP, version, body)
        .await
        .expect_response("SyncGroup must answer");
    SyncResponse::decode(version, response)
}

async fn heartbeat(state: &GatewayState, generation_id: i32, member_id: &str) -> i16 {
    let body = build_heartbeat_request(HEARTBEAT_VERSION, GROUP, generation_id, member_id);
    let response = handle_request_bounded(state, API_KEY_HEARTBEAT, HEARTBEAT_VERSION, body)
        .await
        .expect_response("Heartbeat must answer");
    let mut decoder = Decoder::new(response);
    decoder.read_i32().unwrap(); // throttle_time_ms
    let error = decoder.read_i16().unwrap();
    decoder.read_tagged_fields().unwrap();
    assert_eq!(
        decoder.remaining(),
        0,
        "Heartbeat response has trailing bytes"
    );
    error
}

async fn leave(
    state: &GatewayState,
    version: i16,
    members: &[(&str, Option<&str>)],
) -> LeaveResponse {
    let identities: Vec<(&str, Option<&str>, Option<&str>)> = members
        .iter()
        .map(|(member_id, instance_id)| (*member_id, *instance_id, None))
        .collect();
    let body = build_leave_group_request(version, GROUP, &identities);
    let response = handle_request_bounded(state, API_KEY_LEAVE_GROUP, version, body)
        .await
        .expect_response("LeaveGroup must answer");
    LeaveResponse::decode(version, response)
}

/// Claim a member id, then join with it. Returns the id and the second join's answer, which is
/// `None` while the group's join barrier is still open.
async fn claim_member_id(state: &GatewayState, metadata: &'static [u8]) -> String {
    let protocols: &[(&str, &[u8])] = &[("range", metadata)];
    let claimed = join(state, JOIN_VERSION, &join_params("", protocols)).await;
    assert_eq!(claimed.error, ERROR_MEMBER_ID_REQUIRED);
    claimed.member_id
}

/// Two members through one full rebalance: generation 2, leader first, both awaiting `SyncGroup`.
async fn two_member_group(state: &Arc<GatewayState>) -> (String, String) {
    let leader_protocols: &[(&str, &[u8])] = &[("range", b"leader-subscription")];

    let leader = claim_member_id(state, b"leader-subscription").await;
    let first = join(state, JOIN_VERSION, &join_params(&leader, leader_protocols)).await;
    assert_eq!(first.error, ERROR_NONE);
    assert_eq!(first.generation_id, 1);

    let follower = claim_member_id(state, b"follower-subscription").await;
    let parked = {
        let state = Arc::clone(state);
        let follower = follower.clone();
        tokio::spawn(async move {
            let protocols: &[(&str, &[u8])] = &[("range", b"follower-subscription")];
            join(&state, JOIN_VERSION, &join_params(&follower, protocols)).await
        })
    };
    yield_to_parked().await;

    let rejoined = join(state, JOIN_VERSION, &join_params(&leader, leader_protocols)).await;
    assert_eq!(rejoined.error, ERROR_NONE);
    assert_eq!(rejoined.generation_id, 2);

    let follower_join = parked.await.expect("parked JoinGroup task");
    assert_eq!(follower_join.error, ERROR_NONE);
    assert_eq!(follower_join.generation_id, 2);

    (leader, follower)
}

/// Let a task that is about to park reach its park. Paused time turns this into one scheduler
/// turn plus a 1 ms clock step, not a real wait.
async fn yield_to_parked() {
    tokio::time::sleep(Duration::from_millis(1)).await;
}

// ── Response decoding ───────────────────────────────────────────────────────

#[derive(Debug)]
struct JoinResponse {
    error: i16,
    generation_id: i32,
    protocol_type: Option<String>,
    protocol_name: Option<String>,
    leader: String,
    member_id: String,
    members: Vec<(String, Bytes)>,
}

impl JoinResponse {
    fn decode(version: i16, body: Bytes) -> Self {
        let flexible = version >= 6;
        let mut decoder = Decoder::new(body);
        if version >= 2 {
            decoder.read_i32().unwrap(); // throttle_time_ms
        }
        let error = decoder.read_i16().unwrap();
        let generation_id = decoder.read_i32().unwrap();
        let protocol_type = if version >= 7 {
            decoder.read_compact_nullable_string().unwrap()
        } else {
            None
        };
        let protocol_name = read_nullable(&mut decoder, flexible);
        let leader = read_nullable(&mut decoder, flexible).expect("leader is not nullable");
        if version >= 9 {
            decoder.read_bool().unwrap(); // skip_assignment
        }
        let member_id = read_nullable(&mut decoder, flexible).expect("member id is not nullable");

        let count = read_array_count(&mut decoder, flexible);
        let mut members = Vec::with_capacity(count);
        for _ in 0..count {
            let id = read_nullable(&mut decoder, flexible).expect("member id is not nullable");
            if version >= 5 {
                read_nullable(&mut decoder, flexible); // group_instance_id
            }
            let metadata = read_bytes_field(&mut decoder, flexible);
            if flexible {
                decoder.read_tagged_fields().unwrap();
            }
            members.push((id, metadata));
        }
        if flexible {
            decoder.read_tagged_fields().unwrap();
        }
        assert_eq!(
            decoder.remaining(),
            0,
            "JoinGroup v{version} response has trailing bytes"
        );

        Self {
            error,
            generation_id,
            protocol_type,
            protocol_name,
            leader,
            member_id,
            members,
        }
    }

    fn metadata_of(&self, member_id: &str) -> Option<&Bytes> {
        self.members
            .iter()
            .find(|(id, _)| id == member_id)
            .map(|(_, metadata)| metadata)
    }
}

#[derive(Debug)]
struct SyncResponse {
    error: i16,
    protocol_name: Option<String>,
    assignment: Bytes,
}

impl SyncResponse {
    fn decode(version: i16, body: Bytes) -> Self {
        let mut decoder = Decoder::new(body);
        if version >= 1 {
            decoder.read_i32().unwrap(); // throttle_time_ms
        }
        let error = decoder.read_i16().unwrap();
        let protocol_name = if version >= 5 {
            decoder.read_compact_nullable_string().unwrap(); // protocol_type
            decoder.read_compact_nullable_string().unwrap()
        } else {
            None
        };
        let assignment = read_bytes_field(&mut decoder, version >= 4);
        if version >= 4 {
            decoder.read_tagged_fields().unwrap();
        }
        assert_eq!(
            decoder.remaining(),
            0,
            "SyncGroup v{version} response has trailing bytes"
        );
        Self {
            error,
            protocol_name,
            assignment,
        }
    }
}

#[derive(Debug)]
struct LeaveResponse {
    error: i16,
    /// `(member_id, group_instance_id, error)`, present from v3.
    members: Vec<(String, Option<String>, i16)>,
}

impl LeaveResponse {
    fn decode(version: i16, body: Bytes) -> Self {
        let flexible = version >= 4;
        let mut decoder = Decoder::new(body);
        if version >= 1 {
            decoder.read_i32().unwrap(); // throttle_time_ms
        }
        let error = decoder.read_i16().unwrap();
        let mut members = Vec::new();
        if version >= 3 {
            let count = read_array_count(&mut decoder, flexible);
            for _ in 0..count {
                let member_id =
                    read_nullable(&mut decoder, flexible).expect("member id is not nullable");
                let instance_id = read_nullable(&mut decoder, flexible);
                let member_error = decoder.read_i16().unwrap();
                if flexible {
                    decoder.read_tagged_fields().unwrap();
                }
                members.push((member_id, instance_id, member_error));
            }
        }
        if flexible {
            decoder.read_tagged_fields().unwrap();
        }
        assert_eq!(
            decoder.remaining(),
            0,
            "LeaveGroup v{version} response has trailing bytes"
        );
        Self { error, members }
    }

    fn codes(&self) -> Vec<i16> {
        self.members.iter().map(|(_, _, error)| *error).collect()
    }
}

fn read_nullable(decoder: &mut Decoder, flexible: bool) -> Option<String> {
    if flexible {
        decoder.read_compact_nullable_string().unwrap()
    } else {
        decoder.read_nullable_string().unwrap()
    }
}

fn read_array_count(decoder: &mut Decoder, flexible: bool) -> usize {
    if flexible {
        usize::try_from(decoder.read_varint().unwrap() - 1).expect("count fits usize")
    } else {
        usize::try_from(decoder.read_i32().unwrap()).expect("count fits usize")
    }
}

fn read_bytes_field(decoder: &mut Decoder, flexible: bool) -> Bytes {
    if flexible {
        decoder.read_compact_nullable_bytes().unwrap()
    } else {
        decoder.read_nullable_bytes().unwrap()
    }
    .expect("bytes field is not nullable")
}

// ── JoinGroup ───────────────────────────────────────────────────────────────

#[tokio::test(start_paused = true)]
async fn given_an_empty_member_id_when_joining_at_v9_should_require_a_member_id() {
    let state = test_state(immediate_config());
    let protocols: &[(&str, &[u8])] = &[("range", b"sub")];

    let response = join(&state, 9, &join_params("", protocols)).await;

    assert_eq!(response.error, ERROR_MEMBER_ID_REQUIRED);
    assert_ne!(response.member_id, "");
    assert_eq!(response.generation_id, -1);
    assert_eq!(response.leader, "");
    assert_eq!(response.members, []);
    assert_eq!(
        response.protocol_name, None,
        "v9 encodes an absent protocol name as null"
    );
}

/// `protocol_name` only became nullable on the wire at v7. Below that a client reads it as a
/// non-nullable string, so an error response has to carry an empty one.
#[tokio::test(start_paused = true)]
async fn given_an_empty_member_id_when_joining_at_v6_should_send_an_empty_protocol_name() {
    let state = test_state(immediate_config());
    let protocols: &[(&str, &[u8])] = &[("range", b"sub")];

    let response = join(&state, 6, &join_params("", protocols)).await;

    assert_eq!(response.error, ERROR_MEMBER_ID_REQUIRED);
    assert_eq!(response.protocol_name.as_deref(), Some(""));
}

/// KIP-394 arrived in v4, so an older client never sees `MEMBER_ID_REQUIRED` and is admitted on
/// its first request.
#[tokio::test(start_paused = true)]
async fn given_an_empty_member_id_when_joining_at_v3_should_admit_the_member_directly() {
    let state = test_state(immediate_config());
    let protocols: &[(&str, &[u8])] = &[("range", b"sub")];

    let response = join(&state, 3, &join_params("", protocols)).await;

    assert_eq!(response.error, ERROR_NONE);
    assert_eq!(response.generation_id, 1);
    assert_ne!(response.member_id, "");
    assert_eq!(response.leader, response.member_id);
    assert_eq!(response.protocol_name.as_deref(), Some("range"));
    assert_eq!(response.members.len(), 1);
}

#[tokio::test(start_paused = true)]
async fn given_two_members_when_both_join_should_send_the_roster_only_to_the_leader() {
    let state = test_state(immediate_config());
    let leader_protocols: &[(&str, &[u8])] = &[("range", b"leader-subscription")];

    let leader = claim_member_id(&state, b"leader-subscription").await;
    let first = join(
        &state,
        JOIN_VERSION,
        &join_params(&leader, leader_protocols),
    )
    .await;
    assert_eq!(first.generation_id, 1);
    assert_eq!(first.members.len(), 1);

    let follower = claim_member_id(&state, b"follower-subscription").await;
    let parked = {
        let state = Arc::clone(&state);
        let follower = follower.clone();
        tokio::spawn(async move {
            let protocols: &[(&str, &[u8])] = &[("range", b"follower-subscription")];
            join(&state, JOIN_VERSION, &join_params(&follower, protocols)).await
        })
    };
    yield_to_parked().await;
    assert!(
        !parked.is_finished(),
        "the follower must wait for the leader to rejoin"
    );

    let rejoined = join(
        &state,
        JOIN_VERSION,
        &join_params(&leader, leader_protocols),
    )
    .await;
    let follower_join = parked.await.expect("parked JoinGroup task");

    assert_eq!(rejoined.generation_id, 2);
    assert_eq!(rejoined.leader, leader);
    assert_eq!(rejoined.members.len(), 2);
    assert_eq!(
        rejoined.metadata_of(&leader).map(Bytes::as_ref),
        Some(b"leader-subscription".as_slice())
    );
    assert_eq!(
        rejoined.metadata_of(&follower).map(Bytes::as_ref),
        Some(b"follower-subscription".as_slice()),
        "the leader must receive each member's own subscription bytes, verbatim"
    );
    assert_eq!(follower_join.generation_id, 2);
    assert_eq!(follower_join.leader, leader);
    assert!(
        follower_join.members.is_empty(),
        "a follower runs no assignor and must not receive the roster"
    );
    assert_eq!(follower_join.protocol_type.as_deref(), Some("consumer"));
}

// ── SyncGroup ───────────────────────────────────────────────────────────────

/// Acceptance criterion: two consumers in one group receive a disjoint assignment. The gateway's
/// share of that is the relay - each member is handed back exactly the bytes the leader filed
/// under its id, and nothing else.
#[tokio::test(start_paused = true)]
async fn given_a_leader_assignment_when_syncing_should_deliver_each_member_its_own_blob() {
    let state = test_state(immediate_config());
    let (leader, follower) = two_member_group(&state).await;

    let parked = {
        let state = Arc::clone(&state);
        let follower = follower.clone();
        tokio::spawn(async move {
            sync(
                &state,
                SYNC_VERSION,
                &SyncGroupParams {
                    group_id: GROUP,
                    generation_id: 2,
                    member_id: &follower,
                    ..SyncGroupParams::default()
                },
            )
            .await
        })
    };
    yield_to_parked().await;
    assert!(
        !parked.is_finished(),
        "a follower must wait for the leader's assignment"
    );

    let leader_blob: &[u8] = b"partitions-0-1";
    let follower_blob: &[u8] = b"partitions-2-3";
    let assignments: &[(&str, &[u8])] = &[
        (leader.as_str(), leader_blob),
        (follower.as_str(), follower_blob),
    ];
    let leader_sync = sync(
        &state,
        SYNC_VERSION,
        &SyncGroupParams {
            group_id: GROUP,
            generation_id: 2,
            member_id: &leader,
            assignments,
            ..SyncGroupParams::default()
        },
    )
    .await;
    let follower_sync = parked.await.expect("parked SyncGroup task");

    assert_eq!(leader_sync.error, ERROR_NONE);
    assert_eq!(follower_sync.error, ERROR_NONE);
    assert_eq!(leader_sync.assignment.as_ref(), leader_blob);
    assert_eq!(follower_sync.assignment.as_ref(), follower_blob);
    assert_ne!(leader_sync.assignment, follower_sync.assignment);
    assert_eq!(leader_sync.protocol_name.as_deref(), Some("range"));
}

/// The leader's sync answers every member of its generation, as in Kafka. A rebalance that opens
/// before a parked member runs again does not take that back. The member learns of it from its next
/// heartbeat.
#[tokio::test(start_paused = true)]
async fn given_a_leader_that_synced_when_a_rebalance_opens_first_should_deliver_the_parked_blob() {
    #[derive(Debug)]
    enum Opener {
        Join,
        Leave,
        SessionEnd,
    }
    for opener in [Opener::Join, Opener::Leave, Opener::SessionEnd] {
        let state = test_state(immediate_config());
        let [leader, follower, third] = three_member_group(&state).await;
        let parked = {
            let state = Arc::clone(&state);
            let follower = follower.clone();
            tokio::spawn(async move {
                sync(
                    &state,
                    SYNC_VERSION,
                    &SyncGroupParams {
                        group_id: GROUP,
                        generation_id: 2,
                        member_id: &follower,
                        ..SyncGroupParams::default()
                    },
                )
                .await
            })
        };
        // Half a session, so the third member's ends before those that the leader's sync restarts.
        tokio::time::sleep(Duration::from_secs(5)).await;
        let follower_blob: &[u8] = b"partitions-2-3";
        let leader_sync = sync(
            &state,
            SYNC_VERSION,
            &SyncGroupParams {
                group_id: GROUP,
                generation_id: 2,
                member_id: &leader,
                assignments: &[(follower.as_str(), follower_blob)],
                ..SyncGroupParams::default()
            },
        )
        .await;
        assert_eq!(leader_sync.error, ERROR_NONE);

        // The parked task does not run before this one yields, and each opener acts before that.
        match opener {
            Opener::Join => {
                let protocols: &[(&str, &[u8])] = &[("range", b"sub")];
                let newcomer = claim_member_id(&state, b"sub").await;
                let joining = timeout(
                    PROMPT,
                    join(&state, JOIN_VERSION, &join_params(&newcomer, protocols)),
                )
                .await;
                assert!(joining.is_err(), "the new member waits for the others");
            }
            Opener::Leave => {
                leave(&state, LEAVE_VERSION, &[(third.as_str(), None)]).await;
            }
            Opener::SessionEnd => advance(Duration::from_secs(6)).await,
        }

        let synced = timeout(PROMPT, parked)
            .await
            .expect("the leader's sync must release the parked sync")
            .expect("parked SyncGroup task");
        assert_eq!(synced.error, ERROR_NONE, "{opener:?}");
        assert_eq!(synced.assignment.as_ref(), follower_blob, "{opener:?}");
        assert_eq!(
            heartbeat(&state, 2, &follower).await,
            ERROR_REBALANCE_IN_PROGRESS,
            "{opener:?}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_member_the_leader_omitted_when_syncing_should_return_an_empty_assignment() {
    let state = test_state(immediate_config());
    let (leader, follower) = two_member_group(&state).await;

    let assignments: &[(&str, &[u8])] = &[(leader.as_str(), b"everything")];
    let leader_sync = sync(
        &state,
        SYNC_VERSION,
        &SyncGroupParams {
            group_id: GROUP,
            generation_id: 2,
            member_id: &leader,
            assignments,
            ..SyncGroupParams::default()
        },
    )
    .await;
    let follower_sync = sync(
        &state,
        SYNC_VERSION,
        &SyncGroupParams {
            group_id: GROUP,
            generation_id: 2,
            member_id: &follower,
            ..SyncGroupParams::default()
        },
    )
    .await;

    assert_eq!(leader_sync.assignment.as_ref(), b"everything");
    assert_eq!(follower_sync.error, ERROR_NONE);
    assert!(follower_sync.assignment.is_empty());
}

#[tokio::test(start_paused = true)]
async fn given_a_wrong_protocol_name_when_syncing_at_v5_should_return_inconsistent_group_protocol()
{
    let state = test_state(immediate_config());
    let (leader, _) = two_member_group(&state).await;

    let response = sync(
        &state,
        SYNC_VERSION,
        &SyncGroupParams {
            group_id: GROUP,
            generation_id: 2,
            member_id: &leader,
            protocol_type: Some("consumer"),
            protocol_name: Some("sticky"),
            ..SyncGroupParams::default()
        },
    )
    .await;

    assert_eq!(response.error, ERROR_INCONSISTENT_GROUP_PROTOCOL);
    assert!(response.assignment.is_empty());
}

#[tokio::test(start_paused = true)]
async fn given_a_stale_generation_when_syncing_should_return_illegal_generation() {
    let state = test_state(immediate_config());
    let (leader, _) = two_member_group(&state).await;

    let response = sync(
        &state,
        SYNC_VERSION,
        &SyncGroupParams {
            group_id: GROUP,
            generation_id: 1,
            member_id: &leader,
            ..SyncGroupParams::default()
        },
    )
    .await;

    assert_eq!(response.error, ERROR_ILLEGAL_GENERATION);
}

/// An assignment blob that records when its last reference is dropped.
struct DropFlag {
    bytes: Vec<u8>,
    dropped: Arc<AtomicBool>,
}

impl AsRef<[u8]> for DropFlag {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

impl Drop for DropFlag {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::SeqCst);
    }
}

/// A follower can park for a whole rebalance waiting on the leader, and only the leader's
/// assignments are ever applied.
#[tokio::test(start_paused = true)]
async fn given_a_follower_parked_in_sync_should_hold_none_of_its_assignment_blobs() {
    let state = test_state(immediate_config());
    let (leader, follower) = two_member_group(&state).await;
    let dropped = Arc::new(AtomicBool::new(false));
    let blob = Bytes::from_owner(DropFlag {
        bytes: vec![0; 1024],
        dropped: Arc::clone(&dropped),
    });
    let parked = {
        let state = Arc::clone(&state);
        let request = SyncRequest {
            group_id: StrBytes::from_static_str(GROUP),
            generation_id: 2,
            group_instance_id: None,
            member_id: StrBytes::from_string(follower.clone()),
            protocol_type: None,
            protocol_name: None,
            assignments: vec![(StrBytes::from_string(follower), blob)],
        };
        tokio::spawn(async move { state.groups.sync(request).await })
    };
    yield_to_parked().await;

    assert!(!parked.is_finished(), "the follower waits for the leader");
    assert!(
        dropped.load(Ordering::SeqCst),
        "a parked follower must not keep its assignment blob alive"
    );

    let leader_sync = sync(
        &state,
        SYNC_VERSION,
        &SyncGroupParams {
            group_id: GROUP,
            generation_id: 2,
            member_id: &leader,
            ..SyncGroupParams::default()
        },
    )
    .await;
    assert_eq!(leader_sync.error, ERROR_NONE);
    let released = parked.await.expect("parked SyncGroup task");
    assert_eq!(released.error, ERROR_NONE);
}

/// The handler must release the frame a parked sync arrived in, not only the coordinator's copy.
#[tokio::test(start_paused = true)]
async fn given_a_follower_parked_in_sync_should_release_its_request_frame() {
    let state = test_state(immediate_config());
    let (leader, follower) = two_member_group(&state).await;
    let dropped = Arc::new(AtomicBool::new(false));
    let body = build_sync_group_request(
        SYNC_VERSION,
        &SyncGroupParams {
            group_id: GROUP,
            generation_id: 2,
            member_id: &follower,
            assignments: &[(follower.as_str(), &[0; 1024])],
            ..SyncGroupParams::default()
        },
    );
    let frame = Bytes::from_owner(DropFlag {
        bytes: body.to_vec(),
        dropped: Arc::clone(&dropped),
    });
    let parked = {
        let state = Arc::clone(&state);
        tokio::spawn(async move {
            handle_request_bounded(&state, API_KEY_SYNC_GROUP, SYNC_VERSION, frame).await
        })
    };
    yield_to_parked().await;

    assert!(!parked.is_finished(), "the follower waits for the leader");
    assert!(
        dropped.load(Ordering::SeqCst),
        "a parked follower must not keep its request frame alive"
    );

    let leader_sync = sync(
        &state,
        SYNC_VERSION,
        &SyncGroupParams {
            group_id: GROUP,
            generation_id: 2,
            member_id: &leader,
            ..SyncGroupParams::default()
        },
    )
    .await;
    assert_eq!(leader_sync.error, ERROR_NONE);
    parked.await.expect("parked SyncGroup task");
}

// ── Heartbeat ───────────────────────────────────────────────────────────────

#[tokio::test(start_paused = true)]
async fn given_a_stable_group_when_a_new_member_joins_should_answer_heartbeat_rebalance_in_progress()
 {
    let state = test_state(immediate_config());
    let leader_protocols: &[(&str, &[u8])] = &[("range", b"sub")];

    let leader = claim_member_id(&state, b"sub").await;
    join(
        &state,
        JOIN_VERSION,
        &join_params(&leader, leader_protocols),
    )
    .await;
    sync(
        &state,
        SYNC_VERSION,
        &SyncGroupParams {
            group_id: GROUP,
            generation_id: 1,
            member_id: &leader,
            assignments: &[],
            ..SyncGroupParams::default()
        },
    )
    .await;
    assert_eq!(heartbeat(&state, 1, &leader).await, ERROR_NONE);

    let follower = claim_member_id(&state, b"sub").await;
    let parked = {
        let state = Arc::clone(&state);
        let follower = follower.clone();
        tokio::spawn(async move {
            let protocols: &[(&str, &[u8])] = &[("range", b"sub")];
            join(&state, JOIN_VERSION, &join_params(&follower, protocols)).await
        })
    };
    yield_to_parked().await;

    assert_eq!(
        heartbeat(&state, 1, &leader).await,
        ERROR_REBALANCE_IN_PROGRESS,
        "a stable member learns about a rebalance through its heartbeat"
    );

    let rejoined = join(
        &state,
        JOIN_VERSION,
        &join_params(&leader, leader_protocols),
    )
    .await;
    let follower_join = parked.await.expect("parked JoinGroup task");
    assert_eq!(rejoined.generation_id, 2);
    assert_eq!(follower_join.generation_id, 2);
}

/// Acceptance criterion: a heartbeat timeout evicts the member and triggers a rebalance.
#[tokio::test(start_paused = true)]
async fn given_a_missed_heartbeat_when_the_session_expires_should_evict_and_bump_the_generation() {
    let state = test_state(immediate_config());
    let leader_protocols: &[(&str, &[u8])] = &[("range", b"leader-subscription")];
    let (leader, follower) = two_member_group(&state).await;

    // Both sessions are still alive here; the leader refreshes its own, the follower goes quiet.
    advance(Duration::from_secs(6)).await;
    assert_eq!(heartbeat(&state, 2, &leader).await, ERROR_NONE);

    // Past the follower's deadline but not the leader's refreshed one.
    advance(Duration::from_secs(5)).await;
    assert_eq!(
        heartbeat(&state, 2, &leader).await,
        ERROR_REBALANCE_IN_PROGRESS,
        "the expired follower must be evicted and a rebalance started"
    );

    let rejoined = join(
        &state,
        JOIN_VERSION,
        &join_params(&leader, leader_protocols),
    )
    .await;
    assert_eq!(rejoined.error, ERROR_NONE);
    assert_eq!(rejoined.generation_id, 3);
    assert_eq!(rejoined.members.len(), 1);
    assert_eq!(rejoined.metadata_of(&follower), None);

    assert_eq!(
        heartbeat(&state, 2, &follower).await,
        ERROR_UNKNOWN_MEMBER_ID,
        "the evicted member must be told to rejoin from scratch"
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_stale_generation_when_heartbeating_should_return_illegal_generation() {
    let state = test_state(immediate_config());
    let (leader, _) = two_member_group(&state).await;

    assert_eq!(
        heartbeat(&state, 1, &leader).await,
        ERROR_ILLEGAL_GENERATION
    );
}

#[tokio::test(start_paused = true)]
async fn given_an_unknown_group_when_heartbeating_should_return_unknown_member_id() {
    let state = test_state(immediate_config());

    assert_eq!(heartbeat(&state, 1, "ghost").await, ERROR_UNKNOWN_MEMBER_ID);
}

/// Every member's session lapsed while nobody was talking to the group. The next joiner evicts
/// them on arrival instead of waiting out a rebalance window for members that will never rejoin:
/// the group it lands in is brand new, so its generation is 1 and not 2.
#[tokio::test(start_paused = true)]
async fn given_every_member_expired_when_a_new_member_joins_should_start_a_fresh_group() {
    let state = test_state(immediate_config());
    let protocols: &[(&str, &[u8])] = &[("range", b"sub")];

    let first = join(&state, 3, &join_params("", protocols)).await;
    assert_eq!(first.generation_id, 1);

    advance(Duration::from_secs(11)).await;
    let second = join(&state, 3, &join_params("", protocols)).await;

    assert_eq!(second.error, ERROR_NONE);
    assert_eq!(second.generation_id, 1);
    assert_eq!(second.leader, second.member_id);
    assert_eq!(second.members.len(), 1);
    assert_ne!(second.member_id, first.member_id);
}

// ── LeaveGroup ──────────────────────────────────────────────────────────────

/// How long a woken waiter may take to answer. Paused time auto-advances to the next timer, so
/// a waiter still asleep on its own deadline loses this race instead of answering late.
const PROMPT: Duration = Duration::from_millis(5);

async fn sync_leader(state: &GatewayState, generation_id: i32, leader: &str) {
    let response = sync(
        state,
        SYNC_VERSION,
        &SyncGroupParams {
            group_id: GROUP,
            generation_id,
            member_id: leader,
            ..SyncGroupParams::default()
        },
    )
    .await;
    assert_eq!(response.error, ERROR_NONE);
}

/// Three members through one full rebalance: generation 2, the first one leading, all three
/// awaiting `SyncGroup`.
async fn three_member_group(state: &Arc<GatewayState>) -> [String; 3] {
    let protocols: &[(&str, &[u8])] = &[("range", b"sub")];
    let leader = claim_member_id(state, b"sub").await;
    let first = join(state, JOIN_VERSION, &join_params(&leader, protocols)).await;
    assert_eq!(first.generation_id, 1);

    let mut parked = Vec::new();
    let mut followers = Vec::new();
    for _ in 0..2 {
        let follower = claim_member_id(state, b"sub").await;
        followers.push(follower.clone());
        let state = Arc::clone(state);
        parked.push(tokio::spawn(async move {
            let protocols: &[(&str, &[u8])] = &[("range", b"sub")];
            join(&state, JOIN_VERSION, &join_params(&follower, protocols)).await
        }));
        yield_to_parked().await;
    }

    let rejoined = join(state, JOIN_VERSION, &join_params(&leader, protocols)).await;
    assert_eq!(rejoined.generation_id, 2);
    assert_eq!(rejoined.members.len(), 3);
    for task in parked {
        assert_eq!(task.await.expect("parked JoinGroup task").generation_id, 2);
    }
    let [second, third] = <[String; 2]>::try_from(followers).expect("two followers");
    [leader, second, third]
}

/// Acceptance criterion: graceful shutdown releases partitions promptly. Paused time only moves
/// when something sleeps, so the elapsed bound proves no one waited out the leaver's session.
#[tokio::test(start_paused = true)]
async fn given_a_member_leaving_a_stable_group_should_let_the_survivor_rebalance_without_a_session_wait()
 {
    let state = test_state(immediate_config());
    let leader_protocols: &[(&str, &[u8])] = &[("range", b"leader-subscription")];
    let (leader, follower) = two_member_group(&state).await;
    sync_leader(&state, 2, &leader).await;
    let start = Instant::now();

    let left = leave(&state, LEAVE_VERSION, &[(follower.as_str(), None)]).await;
    assert_eq!(left.error, ERROR_NONE);
    assert_eq!(left.codes(), vec![ERROR_NONE]);
    assert_eq!(
        heartbeat(&state, 2, &leader).await,
        ERROR_REBALANCE_IN_PROGRESS
    );
    let rejoined = join(
        &state,
        JOIN_VERSION,
        &join_params(&leader, leader_protocols),
    )
    .await;

    assert_eq!(rejoined.error, ERROR_NONE);
    assert_eq!(rejoined.generation_id, 3);
    let roster: Vec<&str> = rejoined.members.iter().map(|(id, _)| id.as_str()).collect();
    assert_eq!(roster, vec![leader.as_str()]);
    assert!(
        Instant::now() - start < Duration::from_secs(1),
        "the survivor must not wait for the leaver's session to expire"
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_parked_rejoin_when_the_straggler_leaves_should_answer_it_promptly() {
    let state = test_state(immediate_config());
    let (leader, follower) = two_member_group(&state).await;
    sync_leader(&state, 2, &leader).await;
    let parked = {
        let state = Arc::clone(&state);
        let leader = leader.clone();
        tokio::spawn(async move {
            let protocols: &[(&str, &[u8])] = &[("range", b"leader-subscription")];
            join(&state, JOIN_VERSION, &join_params(&leader, protocols)).await
        })
    };
    yield_to_parked().await;
    assert!(!parked.is_finished(), "the leader waits for the follower");

    leave(&state, LEAVE_VERSION, &[(follower.as_str(), None)]).await;

    let rejoined = timeout(PROMPT, parked)
        .await
        .expect("the leave must release the parked rejoin")
        .expect("parked JoinGroup task");
    assert_eq!(rejoined.error, ERROR_NONE);
    assert_eq!(rejoined.generation_id, 3);
}

#[tokio::test(start_paused = true)]
async fn given_a_follower_parked_in_sync_when_another_member_leaves_should_answer_rebalance_in_progress()
 {
    let state = test_state(immediate_config());
    let [_leader, second, third] = three_member_group(&state).await;
    let parked = {
        let state = Arc::clone(&state);
        tokio::spawn(async move {
            sync(
                &state,
                SYNC_VERSION,
                &SyncGroupParams {
                    group_id: GROUP,
                    generation_id: 2,
                    member_id: &second,
                    ..SyncGroupParams::default()
                },
            )
            .await
        })
    };
    yield_to_parked().await;
    assert!(!parked.is_finished(), "a follower waits for the leader");

    leave(&state, LEAVE_VERSION, &[(third.as_str(), None)]).await;

    let synced = timeout(PROMPT, parked)
        .await
        .expect("the leave must release the parked sync")
        .expect("parked SyncGroup task");
    assert_eq!(synced.error, ERROR_REBALANCE_IN_PROGRESS);
}

/// The member's `LeaveGroup` arrives on another connection while its own `JoinGroup` is parked,
/// which is what a client that timed out and reconnected sends.
#[tokio::test(start_paused = true)]
async fn given_a_leaving_member_with_a_parked_join_should_answer_that_join_unknown_member_id() {
    let state = test_state(immediate_config());
    let (leader, follower) = two_member_group(&state).await;
    sync_leader(&state, 2, &leader).await;
    let parked = {
        let state = Arc::clone(&state);
        let follower = follower.clone();
        tokio::spawn(async move {
            let changed: &[(&str, &[u8])] = &[("range", b"new-subscription")];
            join(&state, JOIN_VERSION, &join_params(&follower, changed)).await
        })
    };
    yield_to_parked().await;
    assert!(!parked.is_finished(), "the follower waits for the leader");

    leave(&state, LEAVE_VERSION, &[(follower.as_str(), None)]).await;

    let answered = timeout(PROMPT, parked)
        .await
        .expect("the leave must answer the member's own parked join")
        .expect("parked JoinGroup task");
    assert_eq!(answered.error, ERROR_UNKNOWN_MEMBER_ID);
}

/// librdkafka only ever sends v0 or v1 and reads nothing but the top-level code.
#[tokio::test(start_paused = true)]
async fn given_a_leave_at_v0_should_answer_with_a_top_level_code() {
    let state = test_state(immediate_config());
    let (_leader, follower) = two_member_group(&state).await;

    let first = leave(&state, 0, &[(follower.as_str(), None)]).await;
    let second = leave(&state, 0, &[(follower.as_str(), None)]).await;

    assert_eq!(first.error, ERROR_NONE);
    assert_eq!(second.error, ERROR_UNKNOWN_MEMBER_ID);
}

/// Every advertised version must succeed through the handler, not only the ones a fixture or a
/// batching test happens to use: librdkafka sends v0-v1 and Java v3-v5.
#[tokio::test(start_paused = true)]
async fn given_each_supported_version_when_a_member_leaves_should_succeed() {
    for version in 0..=5 {
        let state = test_state(immediate_config());
        let (_leader, follower) = two_member_group(&state).await;

        let left = leave(&state, version, &[(follower.as_str(), None)]).await;

        assert_eq!(left.error, ERROR_NONE, "LeaveGroup v{version}");
        if version >= 3 {
            assert_eq!(left.codes(), vec![ERROR_NONE], "LeaveGroup v{version}");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_v3_leave_for_two_members_should_answer_each_in_request_order() {
    let state = test_state(immediate_config());
    let (_leader, follower) = two_member_group(&state).await;

    let left = leave(&state, 3, &[("ghost", None), (follower.as_str(), None)]).await;

    assert_eq!(left.error, ERROR_NONE);
    assert_eq!(
        left.members,
        vec![
            ("ghost".to_owned(), None, ERROR_UNKNOWN_MEMBER_ID),
            (follower, None, ERROR_NONE),
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn given_an_unknown_group_when_leaving_at_v5_should_answer_unknown_member_id_per_member() {
    let state = test_state(immediate_config());

    let left = leave(&state, 5, &[("ghost", None), ("", Some("instance"))]).await;

    assert_eq!(left.error, ERROR_NONE);
    assert_eq!(
        left.codes(),
        vec![ERROR_UNKNOWN_MEMBER_ID, ERROR_UNKNOWN_MEMBER_ID]
    );
    let protocols: &[(&str, &[u8])] = &[("range", b"sub")];
    let rejoin = join(&state, JOIN_VERSION, &join_params("ghost", protocols)).await;
    assert_eq!(rejoin.error, ERROR_UNKNOWN_MEMBER_ID);
}

/// A Java client raises `IllegalStateException` on more than one member response, and admin
/// `removeMembersFromConsumerGroup` keys results by the echoed pair. A static member that came
/// back replaced its old incarnation, so the leave removes one holder and answers once, with what
/// was sent.
#[tokio::test(start_paused = true)]
async fn given_a_replaced_static_member_when_left_by_instance_should_answer_one_member() {
    let state = test_state(immediate_config());
    let protocols: &[(&str, &[u8])] = &[("range", b"sub")];
    let static_params = |member_id| JoinGroupParams {
        group_instance_id: Some("instance-a"),
        ..join_params(member_id, protocols)
    };
    let first = join(&state, JOIN_VERSION, &static_params(""))
        .await
        .member_id;
    let returned = join(&state, JOIN_VERSION, &static_params("")).await;
    assert_eq!(returned.error, ERROR_NONE);
    assert_ne!(returned.member_id, first);

    let left = leave(&state, LEAVE_VERSION, &[("", Some("instance-a"))]).await;

    assert_eq!(
        left.members,
        vec![(String::new(), Some("instance-a".to_owned()), ERROR_NONE)]
    );
    assert_eq!(heartbeat(&state, 1, &first).await, ERROR_UNKNOWN_MEMBER_ID);
    assert_eq!(
        heartbeat(&state, 1, &returned.member_id).await,
        ERROR_UNKNOWN_MEMBER_ID
    );
}

/// The replacement's wake must reach the old incarnation's join parked on the barrier and fence
/// it, not leave it waiting out the rebalance window.
#[tokio::test(start_paused = true)]
async fn given_a_static_join_parked_while_preparing_when_its_instance_returns_should_answer_it_fenced()
 {
    let state = test_state(immediate_config());
    let protocols: &[(&str, &[u8])] = &[("range", b"sub")];
    let leader = join(
        &state,
        JOIN_VERSION,
        &JoinGroupParams {
            group_instance_id: Some("instance-a"),
            ..join_params("", protocols)
        },
    )
    .await;
    assert_eq!(leader.error, ERROR_NONE);
    let spawn_static_join = || {
        let state = Arc::clone(&state);
        tokio::spawn(async move {
            let protocols: &[(&str, &[u8])] = &[("range", b"sub")];
            let params = JoinGroupParams {
                group_instance_id: Some("instance-b"),
                ..join_params("", protocols)
            };
            join(&state, JOIN_VERSION, &params).await
        })
    };
    let parked = spawn_static_join();
    yield_to_parked().await;
    assert!(!parked.is_finished(), "the barrier waits for the leader");

    let replacement = spawn_static_join();

    let fenced = timeout(PROMPT, parked)
        .await
        .expect("the replacement must answer the parked join")
        .expect("parked JoinGroup task");
    assert_eq!(fenced.error, ERROR_FENCED_INSTANCE_ID);
    replacement.abort();
}

/// Partitions are opaque assignor blobs here, so what proves reassignment is the leader's
/// roster: each generation after a leave must list exactly the members still present.
#[tokio::test(start_paused = true)]
async fn given_n_members_when_they_leave_one_by_one_should_shrink_the_roster_each_generation() {
    let state = test_state(immediate_config());
    let protocols: &[(&str, &[u8])] = &[("range", b"sub")];
    let [leader, second, third] = three_member_group(&state).await;
    sync_leader(&state, 2, &leader).await;

    leave(&state, LEAVE_VERSION, &[(third.as_str(), None)]).await;
    let parked = {
        let state = Arc::clone(&state);
        let leader = leader.clone();
        tokio::spawn(async move {
            let protocols: &[(&str, &[u8])] = &[("range", b"sub")];
            join(&state, JOIN_VERSION, &join_params(&leader, protocols)).await
        })
    };
    yield_to_parked().await;
    let second_join = join(&state, JOIN_VERSION, &join_params(&second, protocols)).await;
    let leader_join = parked.await.expect("parked JoinGroup task");
    assert_eq!(second_join.generation_id, 3);
    assert_eq!(leader_join.generation_id, 3);
    let mut roster: Vec<&str> = leader_join
        .members
        .iter()
        .map(|(id, _)| id.as_str())
        .collect();
    roster.sort_unstable();
    let mut expected = vec![leader.as_str(), second.as_str()];
    expected.sort_unstable();
    assert_eq!(roster, expected);
    sync_leader(&state, 3, &leader).await;

    leave(&state, LEAVE_VERSION, &[(second.as_str(), None)]).await;
    let alone = join(&state, JOIN_VERSION, &join_params(&leader, protocols)).await;
    assert_eq!(alone.generation_id, 4);
    let roster: Vec<&str> = alone.members.iter().map(|(id, _)| id.as_str()).collect();
    assert_eq!(roster, vec![leader.as_str()]);

    leave(&state, LEAVE_VERSION, &[(leader.as_str(), None)]).await;
    let fresh = join(&state, 3, &join_params("", protocols)).await;
    assert_eq!(fresh.error, ERROR_NONE);
    assert_eq!(
        fresh.generation_id, 1,
        "the emptied group is dropped, so the next one starts over"
    );
}

// ── Rejected requests ───────────────────────────────────────────────────────

#[tokio::test(start_paused = true)]
async fn given_a_session_timeout_out_of_range_when_joining_should_return_invalid_session_timeout() {
    let state = test_state(immediate_config());
    let protocols: &[(&str, &[u8])] = &[("range", b"sub")];

    let too_short = join(
        &state,
        JOIN_VERSION,
        &JoinGroupParams {
            session_timeout_ms: 1_000,
            ..join_params("", protocols)
        },
    )
    .await;
    let too_long = join(
        &state,
        JOIN_VERSION,
        &JoinGroupParams {
            session_timeout_ms: 3_600_000,
            ..join_params("", protocols)
        },
    )
    .await;

    assert_eq!(too_short.error, ERROR_INVALID_SESSION_TIMEOUT);
    assert_eq!(too_long.error, ERROR_INVALID_SESSION_TIMEOUT);
}

/// 246 bytes is what an Iggy name leaves for a group id once the `kafka.cg.` offset-key prefix
/// is accounted for, so a longer one could never have its offsets committed.
#[tokio::test(start_paused = true)]
async fn given_an_out_of_range_group_id_when_joining_should_return_invalid_group_id() {
    let state = test_state(immediate_config());
    let protocols: &[(&str, &[u8])] = &[("range", b"sub")];
    let longest = "g".repeat(246);
    let too_long = "g".repeat(247);

    let empty = join(
        &state,
        JOIN_VERSION,
        &JoinGroupParams {
            group_id: "",
            ..join_params("", protocols)
        },
    )
    .await;
    let oversized = join(
        &state,
        JOIN_VERSION,
        &JoinGroupParams {
            group_id: &too_long,
            ..join_params("", protocols)
        },
    )
    .await;
    let accepted = join(
        &state,
        JOIN_VERSION,
        &JoinGroupParams {
            group_id: &longest,
            ..join_params("", protocols)
        },
    )
    .await;

    assert_eq!(empty.error, ERROR_INVALID_GROUP_ID);
    assert_eq!(oversized.error, ERROR_INVALID_GROUP_ID);
    assert_eq!(accepted.error, ERROR_MEMBER_ID_REQUIRED);
}

#[tokio::test(start_paused = true)]
async fn given_a_conflicting_protocol_type_when_joining_should_return_inconsistent_group_protocol()
{
    let state = test_state(immediate_config());
    let protocols: &[(&str, &[u8])] = &[("range", b"sub")];
    join(&state, 3, &join_params("", protocols)).await;

    let response = join(
        &state,
        JOIN_VERSION,
        &JoinGroupParams {
            protocol_type: "connect",
            ..join_params("", protocols)
        },
    )
    .await;

    assert_eq!(response.error, ERROR_INCONSISTENT_GROUP_PROTOCOL);
}

#[tokio::test(start_paused = true)]
async fn given_no_shared_protocol_when_joining_should_return_inconsistent_group_protocol() {
    let state = test_state(immediate_config());
    let first: &[(&str, &[u8])] = &[("range", b"sub")];
    let second: &[(&str, &[u8])] = &[("sticky", b"sub")];
    join(&state, 3, &join_params("", first)).await;

    let response = join(&state, 3, &join_params("", second)).await;

    assert_eq!(response.error, ERROR_INCONSISTENT_GROUP_PROTOCOL);
}

#[tokio::test(start_paused = true)]
async fn given_a_group_at_its_size_cap_when_joining_should_return_group_max_size_reached() {
    let state = test_state(GroupCoordinatorConfig {
        max_members_per_group: 1,
        ..immediate_config()
    });
    let protocols: &[(&str, &[u8])] = &[("range", b"sub")];

    let admitted = join(&state, 3, &join_params("", protocols)).await;
    let rejected = join(&state, 3, &join_params("", protocols)).await;

    assert_eq!(admitted.error, ERROR_NONE);
    assert_eq!(rejected.error, ERROR_GROUP_MAX_SIZE_REACHED);
}

#[tokio::test(start_paused = true)]
async fn given_an_oversized_subscription_when_joining_should_return_invalid_request() {
    let state = test_state(GroupCoordinatorConfig {
        max_member_blob_bytes: 8,
        ..immediate_config()
    });
    let protocols: &[(&str, &[u8])] = &[("range", b"a-subscription-over-eight-bytes")];

    let response = join(&state, 3, &join_params("", protocols)).await;

    assert_eq!(response.error, ERROR_INVALID_REQUEST);
}

/// The member cap applies to each assignment of the leader's `SyncGroup` on its own, whatever the
/// subscription was. An assignment one byte over the cap gets `INVALID_REQUEST` (42) and leaves
/// the group waiting for the leader. An assignment at the cap is kept and handed back.
#[tokio::test(start_paused = true)]
async fn given_an_assignment_over_the_member_cap_when_syncing_should_return_invalid_request() {
    const CAP: usize = 64;
    let state = test_state(GroupCoordinatorConfig {
        max_member_blob_bytes: CAP,
        ..immediate_config()
    });
    let leader = claim_member_id(&state, b"sub").await;
    let protocols: &[(&str, &[u8])] = &[("range", b"sub")];
    let joined = join(&state, JOIN_VERSION, &join_params(&leader, protocols)).await;
    assert_eq!(joined.error, ERROR_NONE);
    let sync_with = |assignment: &'static [u8]| {
        let state = Arc::clone(&state);
        let leader = leader.clone();
        async move {
            sync(
                &state,
                SYNC_VERSION,
                &SyncGroupParams {
                    group_id: GROUP,
                    generation_id: joined.generation_id,
                    member_id: &leader,
                    assignments: &[(leader.as_str(), assignment)],
                    ..SyncGroupParams::default()
                },
            )
            .await
        }
    };

    let over = sync_with(&[0; CAP + 1]).await;
    let at_the_cap = sync_with(&[1; CAP]).await;

    assert_eq!(over.error, ERROR_INVALID_REQUEST);
    assert_eq!(at_the_cap.error, ERROR_NONE);
    assert_eq!(at_the_cap.assignment.as_ref(), [1; CAP]);
}

// ── FindCoordinator ─────────────────────────────────────────────────────────

async fn find_coordinator(
    state: &GatewayState,
    version: i16,
    keys: &[&str],
    key_type: i8,
) -> Decoder {
    let body = build_find_coordinator_request(version, keys, key_type);
    let response = handle_request_bounded(state, API_KEY_FIND_COORDINATOR, version, body)
        .await
        .expect_response("FindCoordinator must answer");
    Decoder::new(response)
}

#[tokio::test(start_paused = true)]
async fn given_a_group_key_when_finding_the_coordinator_at_v0_should_return_this_broker() {
    let state = test_state(immediate_config());
    let broker = BrokerAdvertise::default();

    let mut decoder = find_coordinator(&state, 0, &[GROUP], 0).await;

    assert_eq!(decoder.read_i16().unwrap(), ERROR_NONE);
    assert_eq!(decoder.read_i32().unwrap(), 1, "node id");
    assert_eq!(decoder.read_nullable_string().unwrap(), Some(broker.host));
    assert_eq!(decoder.read_i32().unwrap(), broker.port);
    assert_eq!(decoder.remaining(), 0);
}

#[tokio::test(start_paused = true)]
async fn given_several_keys_when_finding_the_coordinator_at_v4_should_return_one_entry_each() {
    let state = test_state(immediate_config());
    let keys = ["alpha", "beta", "gamma"];

    let mut decoder = find_coordinator(&state, 4, &keys, 0).await;

    decoder.read_i32().unwrap(); // throttle_time_ms
    assert_eq!(read_array_count(&mut decoder, true), keys.len());
    for key in keys {
        assert_eq!(
            decoder.read_compact_nullable_string().unwrap().as_deref(),
            Some(key)
        );
        assert_eq!(decoder.read_i32().unwrap(), 1, "node id");
        decoder.read_compact_nullable_string().unwrap(); // host
        decoder.read_i32().unwrap(); // port
        assert_eq!(decoder.read_i16().unwrap(), ERROR_NONE);
        assert_eq!(decoder.read_compact_nullable_string().unwrap(), None);
        decoder.read_tagged_fields().unwrap();
    }
    decoder.read_tagged_fields().unwrap();
    assert_eq!(decoder.remaining(), 0);
}

/// Transactions are out of scope permanently, so the answer is the code both the Java client and
/// librdkafka treat as fatal, rather than one a transactional producer would spin on forever.
#[tokio::test(start_paused = true)]
async fn given_a_transaction_key_type_when_finding_the_coordinator_should_return_transactional_id_authorization_failed()
 {
    let state = test_state(immediate_config());

    let mut decoder = find_coordinator(&state, 1, &["txn"], 1).await;

    decoder.read_i32().unwrap(); // throttle_time_ms
    assert_eq!(
        decoder.read_i16().unwrap(),
        ERROR_TRANSACTIONAL_ID_AUTHORIZATION_FAILED
    );
    assert!(decoder.read_nullable_string().unwrap().is_some());
    assert_eq!(decoder.read_i32().unwrap(), -1, "node id");
    assert_eq!(decoder.read_nullable_string().unwrap().as_deref(), Some(""));
    assert_eq!(decoder.read_i32().unwrap(), -1, "port");
    assert_eq!(decoder.remaining(), 0);
}

// ── DescribeGroups / ListGroups ─────────────────────────────────────────────

async fn describe(state: &GatewayState, version: i16, groups: &[&str]) -> DescribeResponse {
    let body = build_describe_groups_request(version, groups, false);
    let response = handle_request_bounded(state, API_KEY_DESCRIBE_GROUPS, version, body)
        .await
        .expect_response("DescribeGroups must answer");
    DescribeResponse::decode(version, response)
}

async fn list_groups(
    state: &GatewayState,
    version: i16,
    states: &[&str],
    group_types: &[&str],
) -> ListResponse {
    let body = build_list_groups_request(version, states, group_types);
    let response = handle_request_bounded(state, API_KEY_LIST_GROUPS, version, body)
        .await
        .expect_response("ListGroups must answer");
    ListResponse::decode(version, response)
}

struct DescribeResponse {
    groups: Vec<Described>,
}

struct Described {
    error: i16,
    error_message: Option<String>,
    group_id: String,
    state: String,
    protocol_type: String,
    protocol_data: String,
    members: Vec<DescribedMember>,
    authorized_operations: Option<i32>,
}

struct DescribedMember {
    member_id: String,
    client_id: String,
    client_host: String,
    metadata: Bytes,
    assignment: Bytes,
}

impl DescribeResponse {
    fn decode(version: i16, body: Bytes) -> Self {
        let flexible = version >= 5;
        let mut decoder = Decoder::new(body);
        if version >= 1 {
            decoder.read_i32().unwrap();
        }
        let count = read_array_count(&mut decoder, flexible);
        let mut groups = Vec::with_capacity(count);
        for _ in 0..count {
            let error = decoder.read_i16().unwrap();
            let error_message = if version >= 6 {
                decoder.read_compact_nullable_string().unwrap()
            } else {
                None
            };
            let group_id = read_nullable(&mut decoder, flexible).unwrap_or_default();
            let state = read_nullable(&mut decoder, flexible).unwrap_or_default();
            let protocol_type = read_nullable(&mut decoder, flexible).unwrap_or_default();
            let protocol_data = read_nullable(&mut decoder, flexible).unwrap_or_default();
            let member_count = read_array_count(&mut decoder, flexible);
            let mut members = Vec::with_capacity(member_count);
            for _ in 0..member_count {
                let member_id = read_nullable(&mut decoder, flexible).unwrap_or_default();
                if version >= 4 {
                    let _instance_id = read_nullable(&mut decoder, flexible);
                }
                let client_id = read_nullable(&mut decoder, flexible).unwrap_or_default();
                let client_host = read_nullable(&mut decoder, flexible).unwrap_or_default();
                let metadata = read_bytes_field(&mut decoder, flexible);
                let assignment = read_bytes_field(&mut decoder, flexible);
                if flexible {
                    decoder.read_tagged_fields().unwrap();
                }
                members.push(DescribedMember {
                    member_id,
                    client_id,
                    client_host,
                    metadata,
                    assignment,
                });
            }
            let authorized_operations = if version >= 3 {
                Some(decoder.read_i32().unwrap())
            } else {
                None
            };
            if flexible {
                decoder.read_tagged_fields().unwrap();
            }
            groups.push(Described {
                error,
                error_message,
                group_id,
                state,
                protocol_type,
                protocol_data,
                members,
                authorized_operations,
            });
        }
        if flexible {
            decoder.read_tagged_fields().unwrap();
        }
        assert_eq!(
            decoder.remaining(),
            0,
            "DescribeGroups v{version} trailing bytes"
        );
        Self { groups }
    }
}

struct ListResponse {
    error: i16,
    groups: Vec<Listed>,
}

struct Listed {
    group_id: String,
    protocol_type: String,
    state: Option<String>,
    group_type: Option<String>,
}

impl ListResponse {
    fn decode(version: i16, body: Bytes) -> Self {
        let flexible = version >= 3;
        let mut decoder = Decoder::new(body);
        if version >= 1 {
            decoder.read_i32().unwrap();
        }
        let error = decoder.read_i16().unwrap();
        let count = read_array_count(&mut decoder, flexible);
        let mut groups = Vec::with_capacity(count);
        for _ in 0..count {
            let group_id = read_nullable(&mut decoder, flexible).unwrap_or_default();
            let protocol_type = read_nullable(&mut decoder, flexible).unwrap_or_default();
            let state = if version >= 4 {
                read_nullable(&mut decoder, flexible)
            } else {
                None
            };
            let group_type = if version >= 5 {
                read_nullable(&mut decoder, flexible)
            } else {
                None
            };
            if flexible {
                decoder.read_tagged_fields().unwrap();
            }
            groups.push(Listed {
                group_id,
                protocol_type,
                state,
                group_type,
            });
        }
        if flexible {
            decoder.read_tagged_fields().unwrap();
        }
        assert_eq!(
            decoder.remaining(),
            0,
            "ListGroups v{version} trailing bytes"
        );
        Self { error, groups }
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_running_group_when_describing_and_listing_should_report_members_assignment_and_state()
 {
    let state = test_state(immediate_config());
    let (leader, follower) = two_member_group(&state).await;

    let completing = describe(&state, 6, &[GROUP]).await;
    assert_eq!(completing.groups.len(), 1);
    let group = &completing.groups[0];
    assert_eq!(group.error, ERROR_NONE);
    assert_eq!(group.group_id, GROUP);
    assert_eq!(group.state, "CompletingRebalance");
    assert_eq!(group.protocol_type, "consumer");
    assert_eq!(group.protocol_data, "");
    assert_eq!(group.authorized_operations, Some(i32::MIN));
    assert_eq!(group.members.len(), 2);
    assert!(
        group
            .members
            .iter()
            .all(|member| member.metadata.is_empty()),
        "metadata is the previous generation until the group is Stable"
    );
    assert!(
        group
            .members
            .iter()
            .all(|member| member.assignment.is_empty())
    );

    let listed = list_groups(&state, 5, &[], &[]).await;
    assert_eq!(listed.error, ERROR_NONE);
    assert_eq!(listed.groups.len(), 1);
    assert_eq!(listed.groups[0].group_id, GROUP);
    assert_eq!(listed.groups[0].protocol_type, "consumer");
    assert_eq!(
        listed.groups[0].state.as_deref(),
        Some("CompletingRebalance")
    );
    assert_eq!(listed.groups[0].group_type.as_deref(), Some("classic"));

    let leader_blob: &[u8] = b"partitions-0-1";
    let follower_blob: &[u8] = b"partitions-2-3";
    let synced = sync(
        &state,
        SYNC_VERSION,
        &SyncGroupParams {
            group_id: GROUP,
            generation_id: 2,
            member_id: &leader,
            assignments: &[
                (leader.as_str(), leader_blob),
                (follower.as_str(), follower_blob),
            ],
            ..SyncGroupParams::default()
        },
    )
    .await;
    assert_eq!(synced.error, ERROR_NONE);

    let stable = describe(&state, 0, &[GROUP]).await;
    let group = &stable.groups[0];
    assert_eq!(group.error, ERROR_NONE);
    assert_eq!(group.state, "Stable");
    assert_eq!(group.protocol_data, "range");
    assert!(group.authorized_operations.is_none());
    assert!(
        group
            .members
            .iter()
            .any(|member| member.metadata.as_ref() == b"leader-subscription")
    );
    assert!(
        group
            .members
            .iter()
            .any(|member| member.assignment.as_ref() == leader_blob)
    );
    assert!(
        group
            .members
            .iter()
            .any(|member| member.assignment.as_ref() == follower_blob)
    );

    let listed = list_groups(&state, 0, &[], &[]).await;
    assert_eq!(listed.error, ERROR_NONE);
    assert_eq!(listed.groups.len(), 1);
    assert_eq!(listed.groups[0].group_id, GROUP);
    assert_eq!(listed.groups[0].protocol_type, "consumer");
    assert_eq!(listed.groups[0].state, None);

    let stable_only = list_groups(&state, 5, &["stable"], &[]).await;
    assert_eq!(stable_only.groups.len(), 1);
    let preparing_only = list_groups(&state, 5, &["PreparingRebalance"], &[]).await;
    assert!(preparing_only.groups.is_empty());
    let unknown_state = list_groups(&state, 5, &["not-a-state"], &[]).await;
    assert!(unknown_state.groups.is_empty());
    let classic = list_groups(&state, 5, &[], &["CLASSIC"]).await;
    assert_eq!(classic.groups.len(), 1);
    let consumer_type = list_groups(&state, 5, &[], &["consumer"]).await;
    assert!(consumer_type.groups.is_empty());
}

// ── Permissions ─────────────────────────────────────────────────────────────

/// The Iggy user that a connection signed in as, with `permissions`.
fn signed_in(username: &str, permissions: PrincipalPermissions) -> AuthenticatedPrincipal {
    AuthenticatedPrincipal {
        username: username.to_owned(),
        user: None,
        permissions,
        topic_reads: Arc::default(),
        permissions_known: true,
        cached_login: None,
    }
}

/// Bob may poll messages, which is not a permission on a group. See `docs/ACL_MAPPING.md`.
fn bob() -> AuthenticatedPrincipal {
    signed_in(
        "bob",
        PrincipalPermissions {
            poll_messages: true,
            ..PrincipalPermissions::default()
        },
    )
}

/// The answer to one request of `principal`.
async fn answer_to(
    state: &GatewayState,
    principal: &AuthenticatedPrincipal,
    api_key: i16,
    version: i16,
    body: Bytes,
) -> Bytes {
    let connection = ConnectionState::default();
    handle_connection_request(state, &connection, Some(principal), api_key, version, body)
        .await
        .expect_response("the gateway must answer")
}

/// The error code of a response that starts with `throttle_time_ms` and the code.
fn code_after_throttle(body: Bytes) -> i16 {
    let mut decoder = Decoder::new(body);
    decoder.read_i32().unwrap();
    decoder.read_i16().unwrap()
}

/// Kafka asks for `READ` on the group for each of these requests, also for a member that the
/// request names by its instance id alone.
#[tokio::test(start_paused = true)]
async fn given_a_principal_that_may_read_no_topic_should_refuse_it_each_group_request() {
    const INSTANCE: &str = "orders-1";
    let state = test_state(immediate_config());
    let alice = signed_in(
        "alice",
        PrincipalPermissions {
            read_topics: true,
            ..PrincipalPermissions::default()
        },
    );
    let member = JoinGroupParams {
        group_instance_id: Some(INSTANCE),
        ..join_params("", &[("range", b"subscription")])
    };
    let joined = JoinResponse::decode(
        JOIN_VERSION,
        answer_to(
            &state,
            &alice,
            API_KEY_JOIN_GROUP,
            JOIN_VERSION,
            build_join_group_request(JOIN_VERSION, &member),
        )
        .await,
    );
    assert_eq!((joined.error, joined.generation_id), (ERROR_NONE, 1));
    let member_id = joined.member_id.as_str();
    let assignment = SyncGroupParams {
        group_id: GROUP,
        member_id,
        assignments: &[(member_id, b"partition-0")],
        ..SyncGroupParams::default()
    };
    assert_eq!(
        sync(&state, SYNC_VERSION, &assignment).await.error,
        ERROR_NONE
    );

    for (api, api_key, version, body) in [
        (
            "JoinGroup",
            API_KEY_JOIN_GROUP,
            JOIN_VERSION,
            build_join_group_request(JOIN_VERSION, &member),
        ),
        (
            "SyncGroup",
            API_KEY_SYNC_GROUP,
            SYNC_VERSION,
            build_sync_group_request(SYNC_VERSION, &assignment),
        ),
        (
            "Heartbeat",
            API_KEY_HEARTBEAT,
            HEARTBEAT_VERSION,
            build_heartbeat_request(HEARTBEAT_VERSION, GROUP, 1, member_id),
        ),
        (
            "LeaveGroup",
            API_KEY_LEAVE_GROUP,
            LEAVE_VERSION,
            build_leave_group_request(LEAVE_VERSION, GROUP, &[(member_id, None, None)]),
        ),
        (
            "LeaveGroup by instance id",
            API_KEY_LEAVE_GROUP,
            LEAVE_VERSION,
            build_leave_group_request(LEAVE_VERSION, GROUP, &[("", Some(INSTANCE), None)]),
        ),
    ] {
        let answer = answer_to(&state, &bob(), api_key, version, body).await;
        assert_eq!(
            code_after_throttle(answer),
            ERROR_GROUP_AUTHORIZATION_FAILED,
            "{api}"
        );
    }

    let described = describe(&state, 6, &[GROUP]).await;
    let group = &described.groups[0];
    let members: Vec<&str> = group
        .members
        .iter()
        .map(|member| member.member_id.as_str())
        .collect();
    assert_eq!((group.state.as_str(), members), ("Stable", vec![member_id]));
    assert_eq!(heartbeat(&state, 1, member_id).await, ERROR_NONE);
}

/// Kafka answers a group that the principal may not describe with a code, and leaves it out of
/// the list. Iggy's `read_servers` is the cluster `DESCRIBE`, which lists each group.
#[tokio::test(start_paused = true)]
async fn given_a_principal_that_may_read_no_topic_should_show_it_groups_only_with_read_servers() {
    let state = test_state(immediate_config());
    two_member_group(&state).await;
    let carol = signed_in(
        "carol",
        PrincipalPermissions {
            read_servers: true,
            ..PrincipalPermissions::default()
        },
    );
    let mut described = Vec::new();
    let mut listed = Vec::new();

    for principal in [bob(), carol] {
        let body = build_describe_groups_request(6, &[GROUP, "payments", GROUP], false);
        let answer = answer_to(&state, &principal, API_KEY_DESCRIBE_GROUPS, 6, body).await;
        described.push(DescribeResponse::decode(6, answer).groups);
        let body = build_list_groups_request(5, &[], &[]);
        let answer = answer_to(&state, &principal, API_KEY_LIST_GROUPS, 5, body).await;
        listed.push(ListResponse::decode(5, answer));
    }

    let refused: Vec<(&str, i16, &str, usize)> = described[0]
        .iter()
        .map(|group| {
            let (name, state) = (group.group_id.as_str(), group.state.as_str());
            (name, group.error, state, group.members.len())
        })
        .collect();
    assert_eq!(
        refused,
        [
            (GROUP, ERROR_GROUP_AUTHORIZATION_FAILED, "", 0),
            ("payments", ERROR_GROUP_AUTHORIZATION_FAILED, "", 0),
        ]
    );
    assert_eq!((listed[0].error, listed[0].groups.len()), (ERROR_NONE, 0));
    let shown = &described[1][0];
    assert_eq!((shown.error, shown.members.len()), (ERROR_NONE, 2));
    assert_eq!(listed[1].groups[0].group_id, GROUP);
}

#[tokio::test(start_paused = true)]
async fn given_a_joining_member_when_describing_should_report_preparing_rebalance() {
    let state = test_state(GroupCoordinatorConfig::default());
    let leader = claim_member_id(&state, b"sub").await;
    let parked = {
        let state = Arc::clone(&state);
        let leader = leader.clone();
        tokio::spawn(async move {
            let protocols: &[(&str, &[u8])] = &[("range", b"sub")];
            join(&state, JOIN_VERSION, &join_params(&leader, protocols)).await
        })
    };
    yield_to_parked().await;

    let described = describe(&state, 6, &[GROUP]).await;
    assert_eq!(described.groups[0].state, "PreparingRebalance");
    assert_eq!(described.groups[0].protocol_data, "");
    assert_eq!(described.groups[0].members.len(), 1);
    assert!(described.groups[0].members[0].metadata.is_empty());
    assert!(described.groups[0].members[0].assignment.is_empty());

    let listed = list_groups(&state, 4, &["preparingrebalance"], &[]).await;
    assert_eq!(listed.groups.len(), 1);
    assert_eq!(
        listed.groups[0].state.as_deref(),
        Some("PreparingRebalance")
    );

    advance(Duration::from_secs(3)).await;
    let joined = parked.await.expect("parked JoinGroup task");
    assert_eq!(joined.error, ERROR_NONE);
}

#[tokio::test(start_paused = true)]
async fn given_only_a_pending_member_when_listing_should_report_empty() {
    let state = test_state(immediate_config());
    let _member = claim_member_id(&state, b"sub").await;

    let described = describe(&state, 6, &[GROUP]).await;
    assert_eq!(described.groups[0].error, ERROR_NONE);
    assert_eq!(described.groups[0].state, "Empty");
    assert!(described.groups[0].members.is_empty());

    let empty_only = list_groups(&state, 5, &["Empty"], &[]).await;
    assert_eq!(empty_only.groups.len(), 1);
    assert_eq!(empty_only.groups[0].state.as_deref(), Some("Empty"));
    let preparing = list_groups(&state, 5, &["PreparingRebalance"], &[]).await;
    assert!(preparing.groups.is_empty());
}

#[tokio::test(start_paused = true)]
async fn given_an_expired_group_when_listing_should_omit_it_and_describing_should_report_dead() {
    let state = test_state(immediate_config());
    let (leader, _follower) = two_member_group(&state).await;
    let synced = sync(
        &state,
        SYNC_VERSION,
        &SyncGroupParams {
            group_id: GROUP,
            generation_id: 2,
            member_id: &leader,
            assignments: &[(&leader, b"partitions-0")],
            ..SyncGroupParams::default()
        },
    )
    .await;
    assert_eq!(synced.error, ERROR_NONE);

    advance(Duration::from_secs(11)).await;
    let listed = list_groups(&state, 5, &[], &[]).await;
    assert!(
        listed.groups.is_empty(),
        "a group whose sessions are all past is omitted, and listing does not have to tick"
    );

    let described = describe(&state, 6, &[GROUP]).await;
    assert_eq!(described.groups[0].state, "Dead");
    assert_eq!(described.groups[0].error, ERROR_GROUP_ID_NOT_FOUND);
}

#[tokio::test(start_paused = true)]
async fn given_an_unknown_group_when_describing_should_report_dead_without_creating_it() {
    let state = test_state(immediate_config());

    let v6 = describe(&state, 6, &["missing"]).await;
    assert_eq!(v6.groups[0].error, ERROR_GROUP_ID_NOT_FOUND);
    assert_eq!(
        v6.groups[0].error_message.as_deref(),
        Some("Group missing not found.")
    );
    assert_eq!(v6.groups[0].state, "Dead");
    assert!(v6.groups[0].members.is_empty());
    assert_eq!(v6.groups[0].authorized_operations, Some(i32::MIN));

    let v0 = describe(&state, 0, &["missing"]).await;
    assert_eq!(v0.groups[0].error, ERROR_NONE);
    assert_eq!(v0.groups[0].error_message, None);
    assert_eq!(v0.groups[0].state, "Dead");
    assert!(v0.groups[0].authorized_operations.is_none());

    let with_ops = handle_request_bounded(
        &state,
        API_KEY_DESCRIBE_GROUPS,
        3,
        build_describe_groups_request(3, &["missing"], true),
    )
    .await
    .expect_response("DescribeGroups must answer");
    let decoded = DescribeResponse::decode(3, with_ops);
    assert_eq!(decoded.groups[0].authorized_operations, Some(i32::MIN));

    let listed = list_groups(&state, 0, &[], &[]).await;
    assert_eq!(listed.error, ERROR_NONE);
    assert!(listed.groups.is_empty());
}

#[tokio::test(start_paused = true)]
async fn given_repeated_group_ids_when_describing_should_answer_each_distinct_id_once() {
    let state = test_state(immediate_config());
    let protocols: &[(&str, &[u8])] = &[("range", b"sub")];
    join(&state, 3, &join_params("", protocols)).await;

    let described = describe(&state, 6, &[GROUP, "missing", GROUP, "missing"]).await;

    assert_eq!(described.groups.len(), 2);
    assert_eq!(described.groups[0].group_id, GROUP);
    assert_eq!(described.groups[0].error, ERROR_NONE);
    assert_eq!(described.groups[1].group_id, "missing");
    assert_eq!(described.groups[1].state, "Dead");
    assert_eq!(described.groups[1].error, ERROR_GROUP_ID_NOT_FOUND);
}

#[tokio::test(start_paused = true)]
async fn given_a_describe_response_one_byte_over_the_frame_when_describing_should_summarize() {
    let mut state = owned_state(immediate_config(), 8 * 1024 * 1024);
    let blob = vec![b'x'; 400];
    let protocols: &[(&str, &[u8])] = &[("range", blob.as_slice())];
    let joined = join(&state, 3, &join_params("", protocols)).await;
    assert_eq!(joined.error, ERROR_NONE);
    let assignment = vec![b'y'; 400];
    let synced = sync(
        &state,
        3,
        &SyncGroupParams {
            group_id: GROUP,
            generation_id: joined.generation_id,
            member_id: &joined.member_id,
            assignments: &[(&joined.member_id, assignment.as_slice())],
            ..SyncGroupParams::default()
        },
    )
    .await;
    assert_eq!(synced.error, ERROR_NONE);

    let version = 0;
    let encoded = handle_request_bounded(
        &state,
        API_KEY_DESCRIBE_GROUPS,
        version,
        build_describe_groups_request(version, &[GROUP], false),
    )
    .await
    .expect_response("DescribeGroups must answer");
    let frame = response_frame_len(API_KEY_DESCRIBE_GROUPS, version, &encoded);
    state.max_frame_size = frame;
    let repeated = describe(&state, version, &[GROUP, GROUP]).await;
    assert_eq!(
        repeated.groups.len(),
        1,
        "a repeated id is one group, so it still fits the one-group frame"
    );
    assert!(!repeated.groups[0].members[0].assignment.is_empty());

    state.max_frame_size = frame - 1;
    let summarized = describe(&state, version, &[GROUP]).await;
    assert_eq!(summarized.groups[0].error, ERROR_NONE);
    assert_eq!(summarized.groups[0].state, "Stable");
    assert_eq!(summarized.groups[0].protocol_data, "");
    assert!(summarized.groups[0].members[0].metadata.is_empty());
    assert!(summarized.groups[0].members[0].assignment.is_empty());

    let summary_body = handle_request_bounded(
        &state,
        API_KEY_DESCRIBE_GROUPS,
        version,
        build_describe_groups_request(version, &[GROUP], false),
    )
    .await
    .expect_response("a summarized DescribeGroups must answer");
    let summary_frame = response_frame_len(API_KEY_DESCRIBE_GROUPS, version, &summary_body);
    state.max_frame_size = summary_frame - 1;
    let errored = describe(&state, version, &[GROUP]).await;
    assert_eq!(errored.groups[0].error, ERROR_UNKNOWN_SERVER_ERROR);
    assert!(errored.groups[0].members.is_empty());

    state.max_frame_size = frame;
    let again = describe(&state, version, &[GROUP]).await;
    assert_eq!(again.groups.len(), 1);
    assert_eq!(again.groups[0].group_id, GROUP);
    assert_eq!(again.groups[0].state, "Stable");
}

#[tokio::test(start_paused = true)]
async fn given_a_list_response_one_byte_past_the_frame_cap_when_listing_should_truncate() {
    let mut state = owned_state(immediate_config(), 8 * 1024 * 1024);
    let protocols: &[(&str, &[u8])] = &[("range", b"sub")];
    join(&state, 3, &join_params("", protocols)).await;

    let version = 0;
    let encoded = handle_request_bounded(
        &state,
        API_KEY_LIST_GROUPS,
        version,
        build_list_groups_request(version, &[], &[]),
    )
    .await
    .expect_response("ListGroups must answer");
    let frame = response_frame_len(API_KEY_LIST_GROUPS, version, &encoded);

    // One byte under what the one listed group needs: truncated to zero groups rather than
    // closing the connection, since this is server-sized state outgrowing a client-chosen
    // frame size, not a malformed request.
    state.max_frame_size = frame - 1;
    let truncated = list_groups(&state, version, &[], &[]).await;
    assert!(
        truncated.groups.is_empty(),
        "ListGroups truncates rather than closing when the encoded frame would pass \
         max_frame_size"
    );

    state.max_frame_size = frame;
    let listed = list_groups(&state, version, &[], &[]).await;
    assert_eq!(listed.groups.len(), 1);
    assert_eq!(listed.groups[0].group_id, GROUP);
}

#[tokio::test(start_paused = true)]
async fn given_a_truncated_describe_groups_body_when_handled_should_close_the_connection() {
    let state = test_state(immediate_config());
    let outcome = handle_request_bounded(
        &state,
        API_KEY_DESCRIBE_GROUPS,
        0,
        Bytes::from_static(&[
            0x00, 0x00, 0x00, 0x01, // one group
            0x00, 0x02, // string length 2
            b'g', // truncated
        ]),
    )
    .await;

    assert!(
        outcome.is_close(),
        "a truncated DescribeGroups body must close the connection"
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_truncated_list_groups_body_when_handled_should_return_invalid_request() {
    let state = test_state(immediate_config());
    let response = handle_request_bounded(
        &state,
        API_KEY_LIST_GROUPS,
        4,
        Bytes::from_static(&[
            0x02, // one states_filter entry
            0x03, // compact string claims 2 bytes
            b'x', // truncated
        ]),
    )
    .await
    .expect_response("ListGroups reports a decode failure as INVALID_REQUEST");
    let mut decoder = Decoder::new(response);

    assert_eq!(decoder.read_i32().unwrap(), 0);
    assert_eq!(decoder.read_i16().unwrap(), ERROR_INVALID_REQUEST);
    assert_eq!(decoder.read_varint().unwrap(), 1);
    assert_eq!(decoder.read_varint().unwrap(), 0);
    assert_eq!(decoder.remaining(), 0);
}

// ── Over a real TCP listener ────────────────────────────────────────────────

/// The in-process tests drive one `GatewayState` directly. This one proves the connection loop
/// itself parks and resumes: a follower's `SyncGroup` sits unanswered on its own socket until
/// the leader's arrives on another.
#[tokio::test]
async fn given_two_tcp_clients_when_they_join_and_sync_should_each_receive_their_own_assignment() {
    let (addr, _shutdown) = spawn_test_server_with_config(GatewayConfig {
        group: immediate_config(),
        ..GatewayConfig::default()
    })
    .await;

    let mut leader_stream = TcpStream::connect(addr).await.expect("connect leader");
    let mut follower_stream = TcpStream::connect(addr).await.expect("connect follower");

    let leader_protocols: &[(&str, &[u8])] = &[("range", b"leader-subscription")];
    let follower_protocols: &[(&str, &[u8])] = &[("range", b"follower-subscription")];

    let leader = tcp_join(&mut leader_stream, &join_params("", leader_protocols))
        .await
        .member_id;
    let first = tcp_join(&mut leader_stream, &join_params(&leader, leader_protocols)).await;
    assert_eq!(first.generation_id, 1);

    let follower = tcp_join(&mut follower_stream, &join_params("", follower_protocols))
        .await
        .member_id;
    // The follower's rejoin blocks until the leader rejoins, so only the request is written here.
    write_request(
        &mut follower_stream,
        API_KEY_JOIN_GROUP,
        JOIN_VERSION,
        2,
        &build_join_group_request(JOIN_VERSION, &join_params(&follower, follower_protocols)),
    )
    .await;

    let rejoined = tcp_join(&mut leader_stream, &join_params(&leader, leader_protocols)).await;
    assert_eq!(rejoined.generation_id, 2);
    assert_eq!(rejoined.members.len(), 2);
    let follower_join = read_join(&mut follower_stream).await;
    assert_eq!(follower_join.generation_id, 2);
    assert_eq!(follower_join.members, []);

    write_request(
        &mut follower_stream,
        API_KEY_SYNC_GROUP,
        SYNC_VERSION,
        3,
        &build_sync_group_request(
            SYNC_VERSION,
            &SyncGroupParams {
                group_id: GROUP,
                generation_id: 2,
                member_id: &follower,
                ..SyncGroupParams::default()
            },
        ),
    )
    .await;

    let leader_blob: &[u8] = b"partitions-0-1";
    let follower_blob: &[u8] = b"partitions-2-3";
    let assignments: &[(&str, &[u8])] = &[
        (leader.as_str(), leader_blob),
        (follower.as_str(), follower_blob),
    ];
    write_request(
        &mut leader_stream,
        API_KEY_SYNC_GROUP,
        SYNC_VERSION,
        4,
        &build_sync_group_request(
            SYNC_VERSION,
            &SyncGroupParams {
                group_id: GROUP,
                generation_id: 2,
                member_id: &leader,
                assignments,
                ..SyncGroupParams::default()
            },
        ),
    )
    .await;

    let leader_sync = read_sync(&mut leader_stream).await;
    let follower_sync = read_sync(&mut follower_stream).await;

    assert_eq!(leader_sync.assignment.as_ref(), leader_blob);
    assert_eq!(follower_sync.assignment.as_ref(), follower_blob);
}

/// librdkafka's version (v1, header v1) and the flexible one (v5, header v2) over real sockets.
#[tokio::test]
async fn given_two_tcp_clients_when_one_leaves_should_let_the_other_rejoin_alone() {
    for leave_version in [1, 5] {
        tcp_leave_scenario(leave_version).await;
    }
}

async fn tcp_leave_scenario(leave_version: i16) {
    let (addr, _shutdown) = spawn_test_server_with_config(GatewayConfig {
        group: immediate_config(),
        ..GatewayConfig::default()
    })
    .await;
    let mut leader_stream = TcpStream::connect(addr).await.expect("connect leader");
    let mut follower_stream = TcpStream::connect(addr).await.expect("connect follower");
    let protocols: &[(&str, &[u8])] = &[("range", b"sub")];

    let leader = tcp_join(&mut leader_stream, &join_params("", protocols))
        .await
        .member_id;
    tcp_join(&mut leader_stream, &join_params(&leader, protocols)).await;
    let follower = tcp_join(&mut follower_stream, &join_params("", protocols))
        .await
        .member_id;
    write_request(
        &mut follower_stream,
        API_KEY_JOIN_GROUP,
        JOIN_VERSION,
        2,
        &build_join_group_request(JOIN_VERSION, &join_params(&follower, protocols)),
    )
    .await;
    let rejoined = tcp_join(&mut leader_stream, &join_params(&leader, protocols)).await;
    assert_eq!(rejoined.generation_id, 2);
    assert_eq!(read_join(&mut follower_stream).await.generation_id, 2);
    write_request(
        &mut leader_stream,
        API_KEY_SYNC_GROUP,
        SYNC_VERSION,
        3,
        &build_sync_group_request(
            SYNC_VERSION,
            &SyncGroupParams {
                group_id: GROUP,
                generation_id: 2,
                member_id: &leader,
                ..SyncGroupParams::default()
            },
        ),
    )
    .await;
    assert_eq!(read_sync(&mut leader_stream).await.error, ERROR_NONE);

    write_request(
        &mut follower_stream,
        API_KEY_LEAVE_GROUP,
        leave_version,
        4,
        &build_leave_group_request(leave_version, GROUP, &[(&follower, None, None)]),
    )
    .await;
    let payload = read_response_frame(&mut follower_stream, 8 * 1024 * 1024).await;
    let (correlation_id, body) =
        parse_response_payload(API_KEY_LEAVE_GROUP, leave_version, payload);
    assert_eq!(correlation_id, 4);
    let left = LeaveResponse::decode(leave_version, body);
    assert_eq!(left.error, ERROR_NONE, "v{leave_version}");

    write_request(
        &mut leader_stream,
        API_KEY_HEARTBEAT,
        HEARTBEAT_VERSION,
        5,
        &build_heartbeat_request(HEARTBEAT_VERSION, GROUP, 2, &leader),
    )
    .await;
    let payload = read_response_frame(&mut leader_stream, 8 * 1024 * 1024).await;
    let (_, body) = parse_response_payload(API_KEY_HEARTBEAT, HEARTBEAT_VERSION, payload);
    assert_eq!(
        &body[4..6],
        &ERROR_REBALANCE_IN_PROGRESS.to_be_bytes(),
        "v{leave_version}"
    );

    let alone = tcp_join(&mut leader_stream, &join_params(&leader, protocols)).await;
    assert_eq!(alone.generation_id, 3, "v{leave_version}");
    assert_eq!(alone.members.len(), 1, "v{leave_version}");
}

/// The `given_a_running_group_when_describing_and_listing_*` tests above all drive
/// `handle_request_bounded` directly, bypassing real TCP dispatch and response headers. This
/// creates a live group through a real `JoinGroup`/`SyncGroup` round trip over one socket, then
/// issues real `DescribeGroups` and `ListGroups` requests on that same connection and decodes
/// their actual wire responses - the real-wire harness this crate already uses for `JoinGroup`/
/// `SyncGroup`/`LeaveGroup` above, now covering the admin-view APIs those tests never reached.
#[tokio::test]
async fn given_a_live_group_over_tcp_should_describe_and_list_it_through_the_real_listener() {
    let (addr, _shutdown) = spawn_test_server_with_config(GatewayConfig {
        group: immediate_config(),
        ..GatewayConfig::default()
    })
    .await;
    let mut stream = TcpStream::connect(addr).await.expect("connect");

    let protocols: &[(&str, &[u8])] = &[("range", b"sub")];
    // KIP-394: the first join with no member id only allocates one and answers
    // MEMBER_ID_REQUIRED; the member must rejoin with that id to actually complete the join.
    let member = tcp_join(&mut stream, &join_params("", protocols))
        .await
        .member_id;
    let joined = tcp_join(&mut stream, &join_params(&member, protocols)).await;
    assert_eq!(joined.generation_id, 1);
    write_request(
        &mut stream,
        API_KEY_SYNC_GROUP,
        SYNC_VERSION,
        2,
        &build_sync_group_request(
            SYNC_VERSION,
            &SyncGroupParams {
                group_id: GROUP,
                generation_id: 1,
                member_id: &member,
                assignments: &[(member.as_str(), b"partitions-0")],
                ..SyncGroupParams::default()
            },
        ),
    )
    .await;
    let synced = read_sync(&mut stream).await;
    assert_eq!(synced.assignment.as_ref(), b"partitions-0");

    write_request(
        &mut stream,
        API_KEY_DESCRIBE_GROUPS,
        6,
        3,
        &build_describe_groups_request(6, &[GROUP], false),
    )
    .await;
    let described = read_describe_groups(&mut stream, 6).await;
    assert_eq!(described.groups.len(), 1);
    assert_eq!(described.groups[0].group_id, GROUP);
    assert_eq!(described.groups[0].state, "Stable");
    assert_eq!(described.groups[0].members.len(), 1);
    // The client id of the request headers and the address of the socket, as Kafka reports them.
    let described_member = &described.groups[0].members[0];
    assert_eq!(described_member.member_id, member);
    assert!(member.starts_with(&format!("{CLIENT_ID}-")));
    assert_eq!(described_member.client_id, CLIENT_ID);
    assert_eq!(described_member.client_host, "/127.0.0.1");

    write_request(
        &mut stream,
        API_KEY_LIST_GROUPS,
        5,
        4,
        &build_list_groups_request(5, &[], &[]),
    )
    .await;
    let listed = read_list_groups(&mut stream, 5).await;
    assert!(
        listed.groups.iter().any(|group| group.group_id == GROUP),
        "the real-TCP DescribeGroups/SyncGroup group must also be visible to ListGroups"
    );
}

async fn write_request(
    stream: &mut TcpStream,
    api_key: i16,
    api_version: i16,
    correlation_id: i32,
    body: &Bytes,
) {
    let frame = build_request_frame(api_key, api_version, correlation_id, Some(CLIENT_ID), body);
    stream.write_all(&frame).await.expect("write request");
}

async fn tcp_join(stream: &mut TcpStream, params: &JoinGroupParams<'_>) -> JoinResponse {
    write_request(
        stream,
        API_KEY_JOIN_GROUP,
        JOIN_VERSION,
        1,
        &build_join_group_request(JOIN_VERSION, params),
    )
    .await;
    read_join(stream).await
}

async fn read_join(stream: &mut TcpStream) -> JoinResponse {
    let payload = read_response_frame(stream, 8 * 1024 * 1024).await;
    let (_, body) = parse_response_payload(API_KEY_JOIN_GROUP, JOIN_VERSION, payload);
    JoinResponse::decode(JOIN_VERSION, body)
}

async fn read_sync(stream: &mut TcpStream) -> SyncResponse {
    let payload = read_response_frame(stream, 8 * 1024 * 1024).await;
    let (_, body) = parse_response_payload(API_KEY_SYNC_GROUP, SYNC_VERSION, payload);
    SyncResponse::decode(SYNC_VERSION, body)
}

async fn read_describe_groups(stream: &mut TcpStream, version: i16) -> DescribeResponse {
    let payload = read_response_frame(stream, 8 * 1024 * 1024).await;
    let (_, body) = parse_response_payload(API_KEY_DESCRIBE_GROUPS, version, payload);
    DescribeResponse::decode(version, body)
}

async fn read_list_groups(stream: &mut TcpStream, version: i16) -> ListResponse {
    let payload = read_response_frame(stream, 8 * 1024 * 1024).await;
    let (_, body) = parse_response_payload(API_KEY_LIST_GROUPS, version, payload);
    ListResponse::decode(version, body)
}
