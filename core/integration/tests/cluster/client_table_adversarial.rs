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

//! Adversarial specs against the VSR client table's at-most-once guarantees.
//!
//! Each asserts the dedup contract a retrying client needs: the first two at
//! the table's resource edges, the third across the request-id gaps a client
//! that also produces leaves behind.
//!
//! 1. Capacity: a full table refuses new clients without evicting existing
//!    entries. A live client's watermark and cached replies survive registry
//!    pressure, and matching re-registration preserves its epoch so committed
//!    request retries replay instead of executing again.
//! 2. Reply retention: an entry keeps `REPLY_RING_CAPACITY` replies whatever
//!    they weigh and older ones for as long as they fit
//!    `REPLY_RING_RETENTION_BYTES`, so a retry arriving more commits late than
//!    the floor alone would hold still replays its original bytes. The depth is
//!    bounded, not unlimited: a retry that outlives the byte budget is still
//!    answered with the terminal `RequestAlreadyApplied` and no result payload,
//!    which the caller cannot tell apart from a rejection. That edge, and the
//!    fact that neither a state transfer nor a restart carries the deeper
//!    history, are pinned by the consensus crate's unit tests; this file pins
//!    the depth the budget buys on a live server.
//! 3. Sequence gaps: partition sends spend request ids on a plane that keeps no
//!    client table, so the next metadata request arrives with a gap under it.
//!    The entry stores a watermark, not a contiguous sequence, so the gapped
//!    request must execute once and its retry must replay that reply.
//!
//! The frames are hand-crafted on raw TCP sockets, same technique and frame
//! builders as the clients-table restart tests, because the churn needs
//! per-connection client identities and byte-level replay the SDK does not
//! expose. The builders here are parameterized by client id, which is why the
//! restart tests' fixed-identity helpers are not reused directly.

use crate::server::raw_tcp::TEST_BIND_SECRET;
use bytes::{Bytes, BytesMut};
use consensus::client_table::REPLY_RING_CAPACITY;
use iggy::prelude::*;
use iggy_binary_protocol::codec::{WireDecode, WireEncode};
use iggy_binary_protocol::consensus::{
    Command, Operation, ReplyHeader, RequestHeader, read_size_field, result_code,
    result_section_len,
};
use iggy_binary_protocol::requests::messages::{RawMessage, SendMessagesEncoder};
use iggy_binary_protocol::requests::streams::CreateStreamRequest;
use iggy_binary_protocol::requests::users::LoginRegisterRequest;
use iggy_binary_protocol::requests::users::login_register::BindSecret;
use iggy_binary_protocol::responses::users::LoginRegisterResponse;
use iggy_binary_protocol::{
    ClientVersionInfo, HEADER_SIZE, IGGY_PROTOCOL_VERSION, WireIdentifier, WireName, WireOptions,
    WirePartitioning,
};
use integration::harness::TestHarness;
use integration::iggy_harness;
use secrecy::SecretString;
use std::mem::offset_of;
use std::net::SocketAddr;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::{Instant, sleep, timeout};

/// The client whose dedup state each test puts under pressure.
const CLIENT_A: u128 = 0x000A_11CE_0001;

/// New identities refused while every registry slot is protected.
const CHURN_CLIENTS: [u128; 3] = [0x0B0B_0001, 0x0B0B_0002, 0x0B0B_0003];

/// The topic the gap spec produces into, and how many batches it sends before
/// its next metadata request. One batch already gaps the sequence; four makes
/// the distance the table has to tolerate unmistakable.
const GAP_STREAM: &str = "adv-m-gap";
const GAP_TOPIC: &str = "adv-m-gap-topic";
const GAP_BATCHES: u64 = 4;

/// Budget for one committed round-trip (covers transient replays while the
/// single node elects itself after boot).
const COMMIT_BUDGET: Duration = Duration::from_secs(15);

/// Per-attempt reply wait; an unanswered read is a verdict, not a reason to
/// wait longer.
const REPLY_WAIT: Duration = Duration::from_secs(5);

const RETRY_PAUSE: Duration = Duration::from_millis(100);

/// Registry pressure refuses newcomers while preserving live receipts.
#[iggy_harness(cluster_nodes = 1, server(metadata.clients_table_max = "2"))]
async fn given_a_low_client_table_cap_when_connects_churn_should_keep_a_live_dedup_watermark(
    harness: &mut TestHarness,
) {
    let addr = tcp_addr(harness);
    let (mut stream_a, session_a) = register(addr, CLIENT_A).await;
    let payload = create_stream_payload("adv-k-dedup");
    let committed = commit_request(&mut stream_a, CLIENT_A, session_a, 1, &payload).await;

    #[expect(
        clippy::collection_is_never_read,
        reason = "the vector keeps the churn connections open, so their sessions fill the client table while the test replays"
    )]
    let mut churn_streams = Vec::with_capacity(CHURN_CLIENTS.len());
    let mut refused = 0;
    for client in CHURN_CLIENTS {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        refused += usize::from(login_on(&mut stream, client).await.is_none());
        churn_streams.push(stream);
    }
    assert!(
        refused > 0,
        "registry pressure must refuse without eviction"
    );

    match replay_request(&mut stream_a, CLIENT_A, session_a, 1, &payload).await {
        Verdict::Success(replayed) => assert_replayed_from_cache(&committed, &replayed, 1),
        other @ (Verdict::Rejected(_)
        | Verdict::NoResultSection
        | Verdict::Ignored
        | Verdict::Evicted(_)) => panic!("registry pressure erased a live receipt: {other:?}"),
    }
    drop(stream_a);

    let (mut resumed_stream, resumed_session) = register(addr, CLIENT_A).await;
    assert_eq!(resumed_session, session_a);
    match replay_request(&mut resumed_stream, CLIENT_A, resumed_session, 1, &payload).await {
        Verdict::Success(replayed) => assert_replayed_from_cache(&committed, &replayed, 1),
        other @ (Verdict::Rejected(_)
        | Verdict::NoResultSection
        | Verdict::Ignored
        | Verdict::Evicted(_)) => panic!("matching Register lost the original receipt: {other:?}"),
    }
}

/// A retry that arrives after more commits than the unconditional floor holds
/// must still replay its original result while the byte budget covers it.
///
/// Request 1 commits, then more requests than `REPLY_RING_CAPACITY` commit on
/// the same session. Retention past the floor is budgeted in bytes and these
/// replies are small, so request 1's is still cached and its retry answers with
/// the original bytes. Answering `RequestAlreadyApplied` instead tells the
/// caller its operation succeeded while handing back no result, which a slow
/// retrier cannot tell apart from a rejection.
///
/// Scoped to what the budget covers. A retry late enough to outlive it, and one
/// that lands on a replica rebuilt by transfer or restart, still draw the
/// terminal code; the consensus crate's unit tests own those cases.
#[iggy_harness(cluster_nodes = 1)]
async fn given_a_retry_past_the_reply_floor_when_the_retention_budget_still_holds_it_should_replay_from_cache(
    harness: &mut TestHarness,
) {
    let addr = tcp_addr(harness);
    let (mut stream, session) = register(addr, CLIENT_A).await;
    let aged_payload = create_stream_payload("adv-l-aged");
    let committed = commit_request(&mut stream, CLIENT_A, session, 1, &aged_payload).await;

    // More commits than the unconditional floor holds, so passing depends on
    // the byte-budgeted retention rather than on the floor alone.
    let later_requests = REPLY_RING_CAPACITY as u64 + 1;
    for index in 0..later_requests {
        let payload = create_stream_payload(&format!("adv-l-filler-{index}"));
        commit_request(&mut stream, CLIENT_A, session, 2 + index, &payload).await;
    }

    let replay = replay_request(&mut stream, CLIENT_A, session, 1, &aged_payload).await;

    match replay {
        Verdict::Success(replayed) => {
            assert_replayed_from_cache(&committed, &replayed, 1);
        }
        other @ (Verdict::Rejected(_)
        | Verdict::NoResultSection
        | Verdict::Ignored
        | Verdict::Evicted(_)) => panic!(
            "a committed request replayed past the reply floor lost its result: request 1 \
             was applied and confirmed, and {later_requests} newer commits of this size fit \
             the retention budget, so its reply must still replay; a terminal \
             RequestAlreadyApplied tells the client its operation succeeded while handing \
             back no result, which it cannot tell apart from a rejection; got {other:?}"
        ),
    }
}

/// A metadata request that lands above a gap the partition plane opened must
/// still deduplicate.
///
/// Every replicated request on a session spends an id, so producing reaches its next
/// metadata request several ids above the watermark. The entry records the
/// highest committed request rather than a contiguous run, so the gapped
/// request executes once and the retry of its exact frame is answered from the
/// cache. A committed duplicate-name rejection is the proof of re-execution.
#[iggy_harness(cluster_nodes = 1)]
async fn given_partition_batches_spent_request_ids_when_a_metadata_request_is_retried_should_replay_from_cache(
    harness: &mut TestHarness,
) {
    // The topic the batches target is set up over the SDK on its own session,
    // so the raw session below spends ids only on what this spec is about.
    let setup = harness.tcp_root_client().await.unwrap();
    setup
        .create_stream(GAP_STREAM, &StreamCreateOptions::default())
        .await
        .expect("create stream");
    setup
        .create_topic(
            &Identifier::named(GAP_STREAM).unwrap(),
            GAP_TOPIC,
            &TopicCreateOptions {
                partitions_count: Some(1),
                durability: Durability::Persisted,
                ..TopicCreateOptions::default()
            },
        )
        .await
        .expect("create topic");
    let context = crate::server::raw_tcp::partition_context(
        &setup,
        &Identifier::named(GAP_STREAM).unwrap(),
        &Identifier::named(GAP_TOPIC).unwrap(),
        0,
    )
    .await;
    drop(setup);

    let addr = tcp_addr(harness);
    let (mut stream, session) = register(addr, CLIENT_A).await;

    for request in 1..=GAP_BATCHES {
        let batch = send_messages_payload(u128::from(request));
        commit_batch(&mut stream, CLIENT_A, session, request, &batch, context).await;
    }

    let payload = create_stream_payload("adv-m-after-gap");
    let gapped_request = GAP_BATCHES + 1;
    let committed = commit_request(&mut stream, CLIENT_A, session, gapped_request, &payload).await;
    let replay = replay_request(&mut stream, CLIENT_A, session, gapped_request, &payload).await;

    match replay {
        Verdict::Success(replayed) => {
            assert_replayed_from_cache(&committed, &replayed, gapped_request);
        }
        other @ (Verdict::Rejected(_)
        | Verdict::NoResultSection
        | Verdict::Ignored
        | Verdict::Evicted(_)) => panic!(
            "a metadata request above a partition-plane gap lost its dedup: request \
             {gapped_request} committed after {GAP_BATCHES} batches spent the ids below it, \
             so its retry must be answered from the cache rather than re-executed; the \
             watermark is a high-water mark, not a contiguity check; got {other:?}"
        ),
    }

    let changed_payload = create_stream_payload("adv-m-changed-retry");
    match replay_request(
        &mut stream,
        CLIENT_A,
        session,
        gapped_request,
        &changed_payload,
    )
    .await
    {
        Verdict::Success(replayed) => {
            assert_replayed_from_cache(&committed, &replayed, gapped_request);
        }
        other @ (Verdict::Rejected(_)
        | Verdict::NoResultSection
        | Verdict::Ignored
        | Verdict::Evicted(_)) => {
            panic!("changed payload must return the first metadata receipt: {other:?}")
        }
    }
    let observer = harness.tcp_root_client().await.unwrap();
    assert!(
        observer
            .get_stream(&Identifier::named("adv-m-changed-retry").unwrap())
            .await
            .unwrap()
            .is_none(),
        "a changed retry must not create another stream"
    );
}

fn tcp_addr(harness: &TestHarness) -> SocketAddr {
    harness
        .server()
        .tcp_addr()
        .expect("server must expose a TCP address")
}

fn create_stream_payload(name: &str) -> Bytes {
    CreateStreamRequest {
        name: WireName::new(name).unwrap(),
        options: WireOptions::empty(),
    }
    .to_bytes()
}

/// One canonical batch for the gap spec's partition, in the shape
/// `SendMessagesEncoder` writes and admission verifies. `message_id` keeps
/// successive batches distinct on the wire.
fn send_messages_payload(message_id: u128) -> Bytes {
    let stream_id = WireIdentifier::named(GAP_STREAM).unwrap();
    let topic_id = WireIdentifier::named(GAP_TOPIC).unwrap();
    let partitioning = WirePartitioning::PartitionId(0);
    let messages = [RawMessage {
        id: message_id,
        origin_timestamp: 0,
        headers: None,
        payload: b"adv-m-gap-batch",
    }];

    let mut buf = BytesMut::with_capacity(SendMessagesEncoder::encoded_size(
        &stream_id,
        &topic_id,
        &partitioning,
        &messages,
    ));
    SendMessagesEncoder::encode(&mut buf, &stream_id, &topic_id, &partitioning, &messages)
        .expect("send batch encodes");
    buf.freeze()
}

fn request_header(client: u128, session: u64, request: u64, body_len: usize) -> RequestHeader {
    RequestHeader {
        command: Command::Request,
        operation: Operation::CreateStream,
        size: u32::try_from(HEADER_SIZE + body_len).unwrap(),
        client,
        session,
        request,
        ..Default::default()
    }
}

/// Connect and register `client` as root, returning the connection with its
/// bound session id. Replays on transient rejections (right after boot the
/// single node may not have elected itself yet).
async fn register(addr: SocketAddr, client: u128) -> (TcpStream, u64) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let deadline = Instant::now() + COMMIT_BUDGET;
    loop {
        if let Some(session) = login_on(&mut stream, client).await {
            return (stream, session);
        }
        assert!(
            Instant::now() < deadline,
            "register of client {client:#x} did not commit within {COMMIT_BUDGET:?}"
        );
        sleep(RETRY_PAUSE).await;
    }
}

/// Root login/register for `client` on an already-connected socket.
/// `Some(session)` on a committed register, `None` on a transient rejection.
async fn login_on(stream: &mut TcpStream, client: u128) -> Option<u64> {
    let body = LoginRegisterRequest {
        version_info: ClientVersionInfo {
            protocol_version: IGGY_PROTOCOL_VERSION,
            sdk_name: WireName::new("adversarial-raw").unwrap(),
            sdk_version: WireName::new("0.0.1").unwrap(),
        },
        username: WireName::new(DEFAULT_ROOT_USERNAME).unwrap(),
        password: SecretString::from(DEFAULT_ROOT_PASSWORD),
        client_context: None,
        bind_secret: BindSecret::new(Box::new(TEST_BIND_SECRET)),
    }
    .to_bytes();
    let header = RequestHeader {
        command: Command::Request,
        operation: Operation::Register,
        size: u32::try_from(HEADER_SIZE + body.len()).unwrap(),
        client,
        session: 0,
        request: 0,
        ..Default::default()
    };

    match exchange(stream, &header, &body).await.verdict() {
        Verdict::Success(reply) => {
            let response = LoginRegisterResponse::decode_from(&reply.payload)
                .expect("register payload must decode");
            assert_ne!(response.session, 0, "server must bind a nonzero session");
            Some(response.session)
        }
        Verdict::Rejected(code) if is_transient(code) => None,
        Verdict::Evicted(reason) => {
            panic!("register of client {client:#x} was evicted with reason {reason}")
        }
        other @ (Verdict::Rejected(_) | Verdict::NoResultSection | Verdict::Ignored) => {
            panic!("register of client {client:#x} did not commit: {other:?}")
        }
    }
}

/// Send one replicated request on the registered connection and require a
/// committed success within `COMMIT_BUDGET`. Returns the committed reply so a
/// later replay can be compared against it byte for byte.
async fn commit_request(
    stream: &mut TcpStream,
    client: u128,
    session: u64,
    request: u64,
    body: &Bytes,
) -> CommittedReply {
    let header = request_header(client, session, request, body.len());
    let deadline = Instant::now() + COMMIT_BUDGET;
    loop {
        match exchange(stream, &header, body).await.verdict() {
            Verdict::Success(reply) => return reply,
            Verdict::Rejected(code) if is_transient(code) && Instant::now() < deadline => {
                sleep(RETRY_PAUSE).await;
            }
            other @ (Verdict::Rejected(_)
            | Verdict::NoResultSection
            | Verdict::Ignored
            | Verdict::Evicted(_)) => panic!("request {request} did not commit: {other:?}"),
        }
    }
}

/// Send one batch on the partition plane and require it committed. The reply
/// is not result-framed and carries no body, so a zero status is the whole
/// verdict; what this spec needs from it is only the request id it spends.
async fn commit_batch(
    stream: &mut TcpStream,
    client: u128,
    session: u64,
    request: u64,
    body: &Bytes,
    context: PartitionContext,
) {
    let mut header = RequestHeader {
        command: Command::Request,
        operation: Operation::SendMessages,
        size: u32::try_from(HEADER_SIZE + body.len()).unwrap(),
        client,
        session,
        request,
        ..Default::default()
    };
    context.stamp(&mut header);
    let deadline = Instant::now() + COMMIT_BUDGET;
    loop {
        match exchange(stream, &header, body).await {
            Exchange::Reply { status: 0, .. } => return,
            Exchange::Reply { status, .. } if is_transient(status) && Instant::now() < deadline => {
                sleep(RETRY_PAUSE).await;
            }
            other @ (Exchange::Reply { .. } | Exchange::Eviction { .. } | Exchange::Ignored) => {
                panic!(
                    "batch at request {request} did not commit: {:?}",
                    other.verdict()
                )
            }
        }
    }
}

/// Replay `request` and return the first non-transient verdict. Unlike
/// `commit_request` this never panics on a committed rejection: the rejection
/// IS the observation the red specs are after.
async fn replay_request(
    stream: &mut TcpStream,
    client: u128,
    session: u64,
    request: u64,
    body: &Bytes,
) -> Verdict {
    let header = request_header(client, session, request, body.len());
    let deadline = Instant::now() + COMMIT_BUDGET;
    loop {
        let verdict = exchange(stream, &header, body).await.verdict();
        match verdict {
            Verdict::Rejected(code) if is_transient(code) && Instant::now() < deadline => {
                sleep(RETRY_PAUSE).await;
            }
            other @ (Verdict::Success(_)
            | Verdict::Rejected(_)
            | Verdict::NoResultSection
            | Verdict::Ignored
            | Verdict::Evicted(_)) => return other,
        }
    }
}

/// Prove a retry was answered from the dedup cache rather than re-executed:
/// a cached replay is byte-identical to the original committed reply, while a
/// re-apply commits at a fresh op, which changes `op`/`commit` and the frame
/// checksum.
fn assert_replayed_from_cache(original: &CommittedReply, replayed: &CommittedReply, request: u64) {
    let field = |bytes: &[u8; HEADER_SIZE], offset: usize| {
        u64::from_le_bytes(bytes[offset..offset + 8].try_into().unwrap())
    };
    let op_offset = offset_of!(ReplyHeader, op);
    let commit_offset = offset_of!(ReplyHeader, commit);
    assert_eq!(
        field(&replayed.header, op_offset),
        field(&original.header, op_offset),
        "request {request} was re-applied at a new op instead of replayed from cache"
    );
    assert_eq!(
        field(&replayed.header, commit_offset),
        field(&original.header, commit_offset),
        "request {request} replay carries a different commit than the original"
    );
    assert_eq!(
        replayed.payload, original.payload,
        "request {request} replay is not the cached bytes (payloads differ)"
    );
}

/// Everything one request/reply exchange can end in, spelled out so the
/// red-spec panics name the exact failure mode instead of a decode error.
#[derive(Debug)]
enum Verdict {
    /// Committed success; carries the reply header plus the payload after the
    /// result section.
    Success(CommittedReply),
    /// Committed (or pre-consensus transient) rejection code.
    Rejected(u32),
    /// A Reply with no result section, i.e. the empty Reply the server emits
    /// for a replicated request on a transport it has no session for.
    NoResultSection,
    /// No frame within `REPLY_WAIT`.
    Ignored,
    /// Session-terminal Eviction frame; carries the wire reason byte.
    Evicted(u8),
}

/// A committed `Reply`, split into the wire header and the post-result-section
/// payload. The header is boxed to keep it off the stack in `Verdict`.
#[derive(Debug)]
struct CommittedReply {
    header: Box<[u8; HEADER_SIZE]>,
    payload: Bytes,
}

enum Exchange {
    Reply {
        status: u32,
        header: Box<[u8; HEADER_SIZE]>,
        body: Bytes,
    },
    Eviction {
        reason: u8,
    },
    Ignored,
}

impl Exchange {
    fn verdict(self) -> Verdict {
        match self {
            Self::Ignored => Verdict::Ignored,
            Self::Eviction { reason } => Verdict::Evicted(reason),
            // A nonzero status is the pre-commit deny channel (authz etc.);
            // fold it into the rejection space, the codes are shared.
            Self::Reply { status, .. } if status != 0 => Verdict::Rejected(status),
            Self::Reply { header, body, .. } => match result_code(&body) {
                None => Verdict::NoResultSection,
                Some(0) => {
                    let payload_start = result_section_len(&body).unwrap();
                    Verdict::Success(CommittedReply {
                        header,
                        payload: body.slice(payload_start..),
                    })
                }
                Some(code) => Verdict::Rejected(code),
            },
        }
    }
}

/// Write one frame and read one frame off the lockstep connection.
async fn exchange(stream: &mut TcpStream, header: &RequestHeader, body: &Bytes) -> Exchange {
    stream.write_all(bytemuck::bytes_of(header)).await.unwrap();
    if !body.is_empty() {
        stream.write_all(body).await.unwrap();
    }

    let mut reply_header = [0u8; HEADER_SIZE];
    match timeout(REPLY_WAIT, stream.read_exact(&mut reply_header)).await {
        Err(_elapsed) => return Exchange::Ignored,
        Ok(read) => {
            read.expect("reply header read failed");
        }
    }

    let command_offset = offset_of!(RequestHeader, command);
    if reply_header[command_offset] == Command::Eviction as u8 {
        return Exchange::Eviction {
            reason: reply_header[HEADER_SIZE - 1],
        };
    }
    assert_eq!(
        reply_header[command_offset],
        Command::Reply as u8,
        "expected a Reply frame"
    );

    let status_offset = offset_of!(ReplyHeader, status);
    let status = u32::from_le_bytes(
        reply_header[status_offset..status_offset + 4]
            .try_into()
            .unwrap(),
    );

    let total_size = read_size_field(&reply_header).expect("reply size field") as usize;
    let mut body = vec![0u8; total_size - HEADER_SIZE];
    timeout(REPLY_WAIT, stream.read_exact(&mut body))
        .await
        .expect("reply body timed out")
        .expect("reply body read failed");
    Exchange::Reply {
        status,
        header: Box::new(reply_header),
        body: body.into(),
    }
}

const fn is_transient(code: u32) -> bool {
    code == IggyError::TransientNotCommitted.as_code()
        || code == IggyError::TransientNotAccepted.as_code()
        || code == IggyError::NotPrimary.as_code()
}
