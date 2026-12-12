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

//! Metadata and partition consensus groups choose primaries independently.
//! New partitions use their committed placement views, while existing partitions
//! can retain a different primary after a metadata-only election. SDK clients
//! settle on the metadata leader, so both writes to new partitions and group
//! polls of existing partitions must reach an owner that can commit progress.

use std::collections::HashSet;
use std::net::SocketAddr;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use super::STORAGE_PROOF_TIMEOUT;
use super::register_forwarding::connect_without_login;
use bytes::{Bytes, BytesMut};
use futures::StreamExt;
use futures::future::join_all;
use futures::stream::FuturesUnordered;
use iggy::prelude::*;
use iggy_binary_protocol::codes::{
    BIND_SESSION_CODE, GET_CONSUMER_GROUP_CODE, GET_PARTITION_ROUTE_CODE, POLL_MESSAGES_CODE,
    SEND_MESSAGES_CODE, STORE_CONSUMER_OFFSET_CODE,
};
use iggy_binary_protocol::consensus::{RequestHeader, result_code, result_section_len};
use iggy_binary_protocol::requests::consumer_groups::GetConsumerGroupRequest;
use iggy_binary_protocol::requests::consumer_offsets::StoreConsumerOffsetRequest;
use iggy_binary_protocol::requests::messages::send_messages::{RawMessage, SendMessagesEncoder};
use iggy_binary_protocol::requests::messages::{GetPartitionRouteRequest, PollMessagesRequest};
use iggy_binary_protocol::requests::system::BindSessionRequest;
use iggy_binary_protocol::requests::users::login_register::BindSecret;
use iggy_binary_protocol::responses::consumer_groups::ConsumerGroupDetailsResponse;
use iggy_binary_protocol::responses::messages::PartitionRouteResponse;
use iggy_binary_protocol::{
    ClientVersionInfo, IGGY_PROTOCOL_VERSION, WireDecode, WireEncode, WireIdentifier, WireName,
    WirePartitioning,
};
use iggy_common::locking::IggyRwLockFn;
use iggy_common::store_consumer_offset::StoreConsumerOffset;
use iggy_common::wire_conversions::{
    consumer_to_wire, identifier_to_wire, polling_strategy_to_wire,
};
use iggy_common::{
    BinaryTransport, ConsumerOffsetInfo, IggyMessagesBatch, RESYNC_REQUIRED_PARTITION_SENTINEL,
    VsrSessionControl,
};
use integration::harness::disk::{
    PARTITION_RECOVERED_MARKER, leader_node_index_via, read_metadata_superblock_state,
    read_partition_superblock_state,
};
use integration::harness::{TestBinary, TestHarness, wait_for_consumer_group_assignment};
use integration::iggy_harness;
use journal::superblock::{PingPongSuperblock, SuperblockStore};
use reqwest::StatusCode;
use reqwest::header::RETRY_AFTER;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::runtime;
use tokio::time::{Instant, sleep, timeout};

use crate::server::http_client::{
    HttpClient, access_token, applied_op, node_url, until_primary_resolved,
};
use crate::server::raw_tcp;

mod fencing;
mod group_routing;
mod http_relay;
mod metadata_routing;
mod rebalance;
mod relay_backpressure;
mod spread;

const STREAM_NAME: &str = "partition-routing-stream";
const TOPIC_NAME: &str = "partition-routing-topic";
const PARTITION_ID: u32 = 0;
const GROUP_NAME: &str = "partition-routing-group";
const GROUP_PAYLOADS: [&str; 2] = ["group-poll-first", "group-poll-second"];
const RELAY_CONSUMER_ID: u32 = 7;
const RELAYED_PAYLOADS: [&str; 2] = ["relayed-acked", "relayed-unacked"];
/// The marker and the route of an HTTP request that one node relays to another.
const FORWARDED_HEADER: &str = "iggy-forwarded";
const PARTITION_ROUTE_HEADER: &str = "iggy-partition-route";
const SPREAD_PARTITIONS: u32 = 3;
/// A node proves its relay fields under a key derived from the cluster key
/// material, here the `http.jwt` secret, with the context the server freezes.
const RELAY_PROOF_HEADER: &str = "iggy-relay-proof";
const RELAY_KEY_MATERIAL: &str = "0123456789abcdef0123456789abcdef";
const RELAY_KEY_CONTEXT: &str = "apache-iggy server http-relay v1 key->hmac-sha256-key";
const RELAY_PROOF_LIFETIME_MICROS: u64 = 10_000_000;
const PROBES_METRIC: &str = "http_partition_primary_probes_total";
const RELAYS_METRIC: &str = "http_partition_relays_total";
const FLOOR_READS_METRIC: &str = "http_metadata_floor_reads_total";
const SESSION_REGISTERS_METRIC: &str = "http_session_registers_total";
const GROUP_POLL_BUDGET: Duration = Duration::from_secs(20);
// QUIC may use the full 30-second response budget before a dead data connection
// reports an uncertain outcome; recovery then needs a fresh routing attempt.
const DATA_FAILOVER_BUDGET: Duration = Duration::from_secs(60);
const INITIAL_VIEW: u32 = 0;
const METADATA_CHECKPOINT_REQUESTS: usize = 256;
// Keep handcrafted requests distinct from the parent SDK session's low IDs.
pub(super) const RAW_REQUEST_START: u64 = 1 << 63;

/// How long the metadata plane gets to settle on a leader that is not node 0,
/// the state this test needs before it can observe anything.
const PRECONDITION_BUDGET: Duration = Duration::from_secs(20);
const PRECONDITION_POLL: Duration = Duration::from_millis(500);
const REBALANCE_BUDGET: Duration = Duration::from_secs(120);
/// `cluster.commit_busy_heartbeat_timeout` at its default.
const HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(5);
const FENCE_PROBE_INTERVAL: Duration = Duration::from_millis(100);

fn message(payload: &str) -> IggyMessage {
    IggyMessage::from_str(payload).expect("build message")
}

fn send_body(payload: &str) -> SendMessages {
    let messages = vec![message(payload)];
    SendMessages {
        metadata_length: 0,
        stream_id: Identifier::default(),
        topic_id: Identifier::default(),
        partitioning: Partitioning::partition_id(PARTITION_ID),
        batch: IggyMessagesBatch::from(&messages),
        context: None,
    }
}

pub(super) async fn partition_route(
    client: &TcpClient,
    stream: &Identifier,
    topic: &Identifier,
    partition_id: u32,
) -> PartitionRouteResponse {
    let request = GetPartitionRouteRequest {
        stream_id: identifier_to_wire(stream).unwrap(),
        topic_id: identifier_to_wire(topic).unwrap(),
        partition_id,
    }
    .to_bytes();
    timeout(PRECONDITION_BUDGET, async {
        loop {
            match client
                .send_raw_with_response(GET_PARTITION_ROUTE_CODE, request.clone())
                .await
            {
                Ok(reply) => break PartitionRouteResponse::decode_from(&reply).unwrap(),
                Err(IggyError::TransientNotAccepted) => sleep(PRECONDITION_POLL).await,
                Err(error) => panic!("route {stream}/{topic}/{partition_id}: {error}"),
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("partition {stream}/{topic}/{partition_id} never became routable"))
}

async fn append_and_assert_partition_sentinels(
    client: &TcpClient,
    stream: &Identifier,
    topics: &[Identifier],
    phases: &[&str],
) {
    timeout(REBALANCE_BUDGET, async {
        for topic in topics {
            let payload = format!("{topic}:{}", phases.last().unwrap());
            client
                .send_messages(
                    stream,
                    topic,
                    &Partitioning::partition_id(PARTITION_ID),
                    &mut [message(&payload)],
                )
                .await
                .unwrap();
            let polled = client
                .poll_messages(
                    stream,
                    topic,
                    PARTITION_ID,
                    &Consumer::default(),
                    &PollingStrategy::offset(0),
                    PollOptions {
                        count: u32::try_from(phases.len() + 1).unwrap(),
                        ..PollOptions::default()
                    },
                )
                .await
                .unwrap();
            assert_eq!(polled.messages.len(), phases.len(), "{topic}");
            for (message, phase) in polled.messages.iter().zip(phases) {
                assert_eq!(
                    message.payload.as_ref(),
                    format!("{topic}:{phase}").as_bytes()
                );
            }
        }
    })
    .await
    .expect("every partition must preserve and serve its history across rebalancing");
}

/// What routing its HTTP partition requests cost one node, from its counters.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct RoutingCost {
    probes: u64,
    relays: u64,
    floor_reads: u64,
    session_registers: u64,
}

impl RoutingCost {
    async fn of(http: &HttpClient) -> Self {
        let metrics = metrics(http).await;
        Self {
            probes: counter(&metrics, PROBES_METRIC),
            relays: counter(&metrics, RELAYS_METRIC),
            floor_reads: counter(&metrics, FLOOR_READS_METRIC),
            session_registers: counter(&metrics, SESSION_REGISTERS_METRIC),
        }
    }

    const fn since(self, earlier: Self) -> Self {
        Self {
            probes: self.probes - earlier.probes,
            relays: self.relays - earlier.relays,
            floor_reads: self.floor_reads - earlier.floor_reads,
            session_registers: self.session_registers - earlier.session_registers,
        }
    }
}

async fn metrics(http: &HttpClient) -> String {
    let response = http.get("/metrics").await;
    assert_eq!(response.status(), StatusCode::OK, "metrics scrape");
    response.text().await.expect("metrics text")
}

fn counter(metrics: &str, name: &str) -> u64 {
    metrics
        .lines()
        .find_map(|line| line.strip_prefix(name)?.strip_prefix(' ')?.parse().ok())
        .unwrap_or_else(|| panic!("{name} missing from the exposition:\n{metrics}"))
}

#[expect(
    unsafe_code,
    reason = "`kill` takes only integers and touches no memory of this process"
)]
pub(super) fn pause_node(harness: &TestHarness, node: usize, paused: bool) {
    let pid = harness.node(node).pid().expect("the node is running");
    let signal = if paused { libc::SIGSTOP } else { libc::SIGCONT };
    // SAFETY: the signal targets a child this harness owns and has not reaped.
    assert_eq!(unsafe { libc::kill(pid as libc::pid_t, signal) }, 0);
}

async fn status_and_body(response: reqwest::Response) -> (StatusCode, String) {
    let status = response.status();
    (status, response.text().await.expect("response body"))
}

async fn seed_split_primaries(harness: &mut TestHarness) -> (usize, usize, u32) {
    let partition_primary = leader_node_index_via(harness, 0).await;
    let producer = harness
        .root_client_for_node(partition_primary)
        .await
        .unwrap();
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
        .expect("seed messages before separating the consensus views");
    let partition_view =
        read_partition_superblock_state(&harness.node(partition_primary).data_path())
            .map_or(INITIAL_VIEW, |state| state.view);
    assert_eq!(
        partition_view as usize % harness.cluster_size(),
        partition_primary,
        "the seed producer must be on the partition primary"
    );

    // Checkpoint before editing the stopped backup's view, so the fixture
    // preserves a real durable state instead of fabricating its other fields.
    for index in 0..METADATA_CHECKPOINT_REQUESTS {
        producer
            .create_stream(
                &format!("{STREAM_NAME}-{index}"),
                &StreamCreateOptions::default(),
            )
            .await
            .expect("fill the metadata journal to trigger its checkpoint");
    }
    let backup = (partition_primary + 1) % harness.cluster_size();
    timeout(PRECONDITION_BUDGET, async {
        while read_metadata_superblock_state(&harness.node(backup).data_path()).is_none() {
            sleep(PRECONDITION_POLL).await;
        }
    })
    .await
    .expect("the backup must checkpoint before the metadata-only view change");
    advance_backup_metadata_view(harness, backup);
    let metadata_primary = timeout(PRECONDITION_BUDGET, async {
        loop {
            let leader = leader_node_index_via(harness, partition_primary).await;
            if leader != partition_primary {
                break leader;
            }
            sleep(PRECONDITION_POLL).await;
        }
    })
    .await
    .expect("the metadata-only election must move leadership off the live partition primary");
    // The restarted backup refuses partition requests with 58 until a probe of
    // the new metadata primary credits it, and callers send it raw requests.
    // Its partition counts again only once every other voter answered it.
    timeout(STORAGE_PROOF_TIMEOUT, async {
        while !harness.node(backup).partition_admission_open()
            || !harness
                .node(backup)
                .stdout_contains(PARTITION_RECOVERED_MARKER)
        {
            sleep(PRECONDITION_POLL).await;
        }
    })
    .await
    .expect("the restarted backup must admit partition requests and leave storage recovery");

    (partition_primary, metadata_primary, partition_view)
}

fn advance_backup_metadata_view(harness: &mut TestHarness, backup: usize) {
    harness.stop_node(backup).expect("stop only a backup");
    let data_path = harness.node(backup).data_path();
    let mut state = read_metadata_superblock_state(&data_path).expect("backup metadata state");
    // Model a crash after persisting a metadata view change. Keeping log_view
    // and every partition file intact makes the two consensus planes diverge.
    state.view += 1;
    std::thread::spawn(move || {
        compio::runtime::Runtime::new()
            .expect("superblock I/O runtime")
            .block_on(async move {
                PingPongSuperblock::open(data_path.join("metadata"))
                    .await
                    .expect("open the stopped backup's metadata superblock")
                    .write(&state.to_bytes())
                    .await
                    .expect("persist the metadata-only view change");
            });
    })
    .join()
    .expect("superblock writer thread");
    harness.restart_node(backup).expect("restart the backup");
}

// Session-fence probes must reach the selected socket without client routing or retries.
pub(super) async fn data_request(
    data: &mut TcpStream,
    request: &mut RequestHeader,
    code: u32,
    body: &[u8],
    context: Option<PartitionContext>,
) -> Result<Bytes, IggyError> {
    *request = RequestHeader::for_request(
        code,
        request.client,
        request.request.checked_add(1).unwrap(),
        request.session,
        body,
    )
    .unwrap();
    if let Some(context) = context {
        context.stamp(request);
    }
    let (reply, body) = raw_tcp::exchange(data, request, body).await;
    let status = raw_tcp::reply_status(&reply);
    if status != 0 {
        return Err(IggyError::from_code(status));
    }
    let body = Bytes::from(body);
    if request.operation.is_result_framed() {
        match result_code(&body).expect("complete result section") {
            0 => Ok(body.slice(result_section_len(&body).unwrap()..)),
            code => Err(IggyError::from_code(code)),
        }
    } else {
        Ok(body)
    }
}

/// Prove relay fields the way a cluster node does: HMAC-SHA256 under the key
/// BLAKE3 derives from the cluster key material, over the length-prefixed
/// method, path and query, and route, then the expiry in unix microseconds.
fn relay_proof(method: &str, path_and_query: &str, route: &str, expires_at: u64) -> String {
    let key = ring::hmac::Key::new(
        ring::hmac::HMAC_SHA256,
        &blake3::derive_key(RELAY_KEY_CONTEXT, RELAY_KEY_MATERIAL.as_bytes()),
    );
    let mut signed = Vec::new();
    for field in [method, path_and_query, route] {
        signed.extend_from_slice(&(field.len() as u64).to_le_bytes());
        signed.extend_from_slice(field.as_bytes());
    }
    signed.extend_from_slice(&expires_at.to_le_bytes());
    format!(
        "{expires_at},{}",
        hex::encode(ring::hmac::sign(&key, &signed))
    )
}

fn fresh_relay_proof(method: &str, path_and_query: &str, route: &str) -> String {
    relay_proof(
        method,
        path_and_query,
        route,
        IggyTimestamp::now().as_micros() + RELAY_PROOF_LIFETIME_MICROS,
    )
}
