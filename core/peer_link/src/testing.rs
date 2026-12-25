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

//! Test support: batch records built by hand and a peer node on a loopback
//! socket that answers as a test tells it to.

#![expect(
    clippy::unwrap_used,
    clippy::missing_panics_doc,
    reason = "a test double stops at the first broken assumption"
)]

use crate::fetch::{FetchedBatch, FetchedPartition};
use crate::session::PeerSession;
use bytes::{BufMut, BytesMut};
use compio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use compio::net::TcpListener;
use compio::runtime::JoinHandle;
use compio::tls::TlsAcceptor;
use iggy_binary_protocol::batch::{
    BATCH_HEADER_SIZE, BATCH_MESSAGE_HEADER_SIZE, BatchHeader, calculate_batch_checksum,
};
use iggy_binary_protocol::codes::{BIND_SESSION_CODE, GET_CLUSTER_METADATA_CODE, PING_CODE};
use iggy_binary_protocol::consensus::{
    Command, EvictionHeader, EvictionReason, HEADER_SIZE, Operation, REJECTION_SECTION_LEN,
    ReplyHeader, read_size_field, write_rejection_section,
};
use iggy_binary_protocol::responses::system::get_cluster_metadata::{
    ClusterMetadataResponse, ClusterNodeResponse,
};
use iggy_binary_protocol::responses::users::login_register::LoginRegisterResponse;
use iggy_binary_protocol::version::IGGY_PROTOCOL_VERSION;
use iggy_binary_protocol::{PartitionContext, RequestHeader, WireEncode, WireName};
use iggy_common::{IggyError, calculate_checksum};
use server_common::iobuf::Owned;
use std::cell::RefCell;
use std::mem::offset_of;
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::Arc;

/// The partition id that [`fetched_batch`] writes into its batch header.
pub const TEST_PARTITION: u64 = 7;
/// The user id that a [`FakePeer`] signs every session in as.
pub const TEST_USER: u32 = 7;
const FIRST_SESSION: u64 = 100;

/// One batch record whose messages have the offsets `base_offset +
/// first_delta` and up, as the peer sends the piece of a batch that starts at
/// message `first_delta`.
#[must_use]
pub fn batch_record(
    partition_id: u64,
    base_offset: u64,
    first_delta: u32,
    payloads: &[&str],
) -> Vec<u8> {
    let mut blob = Vec::new();
    for (position, payload) in payloads.iter().enumerate() {
        let delta = first_delta + u32::try_from(position).unwrap();
        let mut frame = vec![0_u8; BATCH_MESSAGE_HEADER_SIZE];
        frame[8..24].copy_from_slice(&u128::from(base_offset + u64::from(delta)).to_le_bytes());
        frame[24..28].copy_from_slice(&delta.to_le_bytes());
        frame[28..32].copy_from_slice(&(delta * 10).to_le_bytes());
        frame[36..40].copy_from_slice(&u32::try_from(payload.len()).unwrap().to_le_bytes());
        frame.extend_from_slice(payload.as_bytes());
        let checksum = calculate_checksum(&frame[8..]);
        frame[..8].copy_from_slice(&checksum.to_le_bytes());
        blob.extend_from_slice(&frame);
    }
    let mut header = BatchHeader::new(
        partition_id,
        1_000,
        (BATCH_HEADER_SIZE + blob.len()) as u64,
        u32::try_from(payloads.len()).unwrap(),
    );
    header.base_offset = base_offset;
    header.base_timestamp = 5_000;
    header.batch_checksum = calculate_batch_checksum(&header, &blob);
    let mut record = vec![0_u8; BATCH_HEADER_SIZE];
    header.encode_into(&mut record);
    record.extend_from_slice(&blob);
    record
}

/// [`batch_record`] of [`TEST_PARTITION`] as a fetch returns it.
#[must_use]
pub fn fetched_batch(base_offset: u64, first_delta: u32, payloads: &[&str]) -> FetchedBatch {
    let record = batch_record(TEST_PARTITION, base_offset, first_delta, payloads);
    let mut buffer = Owned::zeroed(FetchedBatch::HEADER_ROOM);
    buffer.extend_from_slice(&record);
    FetchedBatch::from_buffer(buffer).unwrap()
}

/// [`fetched_batch`] with its header changed by `edit`. `resign` gives the
/// piece a checksum that matches the changed header.
#[must_use]
pub fn fetched_batch_with(
    base_offset: u64,
    first_delta: u32,
    payloads: &[&str],
    resign: bool,
    edit: impl FnOnce(&mut BatchHeader),
) -> FetchedBatch {
    let mut record = batch_record(TEST_PARTITION, base_offset, first_delta, payloads);
    let mut header = BatchHeader::decode(&record).unwrap();
    edit(&mut header);
    if resign {
        header.batch_checksum = calculate_batch_checksum(&header, &record[BATCH_HEADER_SIZE..]);
    }
    header.encode_into(&mut record[..BATCH_HEADER_SIZE]);
    let mut buffer = Owned::zeroed(FetchedBatch::HEADER_ROOM);
    buffer.extend_from_slice(&record);
    FetchedBatch::from_buffer(buffer).unwrap()
}

/// The session of the client `client_id` that the metadata op
/// `registered_op` registered.
#[must_use]
pub const fn peer_session(client_id: u128, registered_op: u64) -> PeerSession {
    PeerSession::new(client_id, registered_op)
}

/// A read partition that holds `batches`.
#[must_use]
pub fn partition_of(
    batches: Vec<FetchedBatch>,
    current_offset: u64,
    next_offset: u64,
) -> FetchedPartition {
    FetchedPartition {
        partition_id: 0,
        status: Ok(()),
        current_offset,
        next_offset,
        messages_count: batches
            .iter()
            .map(|batch| batch.header().message_count)
            .sum(),
        context: PartitionContext::default(),
        batches,
    }
}

/// A request as the fake peer received it.
#[derive(Debug, Clone)]
pub struct Request {
    /// The header the request came with.
    pub header: RequestHeader,
    /// The command code of a request that is not replicated, else zero.
    pub code: u32,
    /// The body after the header.
    pub payload: Vec<u8>,
    /// Which accepted connection carried it, from zero.
    pub connection: usize,
}

/// How a [`FakePeer`] answers one request.
pub enum Answer {
    /// Success with this payload.
    Payload(Vec<u8>),
    /// Success of a metadata operation that committed at this op.
    Committed(u64, Vec<u8>),
    /// A refusal in the status of the reply header.
    Status(IggyError),
    /// A refusal in the result section of the reply.
    Rejected(IggyError),
    /// This body as it is.
    Raw(Vec<u8>),
    /// No reply.
    Silent,
    /// The connection closes without a reply.
    Close,
    /// An eviction of the session for this reason.
    Evict(EvictionReason),
}

type Handler = Rc<RefCell<dyn FnMut(&Request) -> Option<Answer>>>;

/// A peer node. The handler answers each request, and `None` takes the
/// default: sign-ins and binds succeed, pings are answered, and the cluster
/// has this one node.
pub struct FakePeer {
    /// Where the peer listens.
    pub address: SocketAddr,
    state: Rc<State>,
    _accept: JoinHandle<()>,
}

struct State {
    address: SocketAddr,
    handler: Handler,
    requests: RefCell<Vec<Request>>,
    registrations: RefCell<u64>,
    connections: RefCell<usize>,
}

impl FakePeer {
    /// A peer on a loopback port of its own, without TLS.
    pub async fn start(handler: impl FnMut(&Request) -> Option<Answer> + 'static) -> Self {
        Self::start_at("127.0.0.1:0".parse().unwrap(), None, handler).await
    }

    /// A peer at `address`, behind TLS when `tls` is set.
    pub async fn start_at(
        address: SocketAddr,
        tls: Option<Arc<rustls::ServerConfig>>,
        handler: impl FnMut(&Request) -> Option<Answer> + 'static,
    ) -> Self {
        let listener = TcpListener::bind(address).await.unwrap();
        let address = listener.local_addr().unwrap();
        let state = Rc::new(State {
            address,
            handler: Rc::new(RefCell::new(handler)),
            requests: RefCell::new(Vec::new()),
            registrations: RefCell::new(0),
            connections: RefCell::new(0),
        });
        let accept_state = Rc::clone(&state);
        let accept = compio::runtime::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                let connection = accept_state.connections.replace_with(|count| *count + 1);
                let state = Rc::clone(&accept_state);
                let tls = tls.clone();
                compio::runtime::spawn(async move {
                    match tls {
                        Some(config) => {
                            if let Ok(stream) = TlsAcceptor::from(config).accept(stream).await {
                                serve(stream, state, connection).await;
                            }
                        }
                        None => serve(stream, state, connection).await,
                    }
                })
                .detach();
            }
        });
        Self {
            address,
            state,
            _accept: accept,
        }
    }

    /// Every request received, in order.
    #[must_use]
    pub fn requests(&self) -> Vec<Request> {
        self.state.requests.borrow().clone()
    }

    /// The requests of command `code` that are not replicated.
    #[must_use]
    pub fn with_code(&self, code: u32) -> Vec<Request> {
        self.requests()
            .into_iter()
            .filter(|request| request.code == code)
            .collect()
    }

    /// The requests of `operation`.
    #[must_use]
    pub fn with_operation(&self, operation: Operation) -> Vec<Request> {
        self.requests()
            .into_iter()
            .filter(|request| request.header.operation == operation)
            .collect()
    }

    /// How many connections the peer accepted.
    #[must_use]
    pub fn connections(&self) -> usize {
        *self.state.connections.borrow()
    }
}

/// The roster of a cluster of the nodes at `addresses`, replica ids from
/// zero, led by the replica `leader`.
#[must_use]
pub fn roster(addresses: &[SocketAddr], leader: u8) -> Vec<u8> {
    let nodes = addresses
        .iter()
        .enumerate()
        .map(|(replica, address)| {
            let replica_id = u8::try_from(replica).unwrap();
            ClusterNodeResponse {
                replica_id,
                name: format!("node-{replica}"),
                ip: address.ip().to_string(),
                tcp_port: address.port(),
                quic_port: 0,
                http_port: 0,
                websocket_port: 0,
                role: u8::from(replica_id != leader),
                status: 0,
            }
        })
        .collect();
    ClusterMetadataResponse {
        name: "peer".to_string(),
        nodes,
    }
    .to_bytes()
    .to_vec()
}

async fn serve<S: AsyncRead + AsyncWrite>(mut stream: S, state: Rc<State>, connection: usize) {
    loop {
        let compio::BufResult(result, header) = stream.read_exact(vec![0_u8; HEADER_SIZE]).await;
        if result.is_err() {
            return;
        }
        let size = read_size_field(&header).unwrap() as usize;
        let compio::BufResult(result, payload) =
            stream.read_exact(vec![0_u8; size - HEADER_SIZE]).await;
        if result.is_err() {
            return;
        }
        let header = bytemuck::checked::pod_read_unaligned::<RequestHeader>(&header);
        let request = Request {
            header,
            code: if header.operation == Operation::NonReplicated {
                u32::from_le_bytes(header.reserved)
            } else {
                0
            },
            payload,
            connection,
        };
        state.requests.borrow_mut().push(request.clone());
        let answer = (state.handler.borrow_mut())(&request);
        let answer = answer.unwrap_or_else(|| state.default_answer(&request));
        let frame = match answer {
            Answer::Silent => continue,
            Answer::Close => return,
            Answer::Evict(reason) => {
                let mut eviction = vec![0_u8; HEADER_SIZE];
                eviction[offset_of!(EvictionHeader, command)] = Command::Eviction as u8;
                eviction[offset_of!(EvictionHeader, reason)] = reason as u8;
                let size = offset_of!(EvictionHeader, size);
                eviction[size..size + 4]
                    .copy_from_slice(&u32::try_from(HEADER_SIZE).unwrap().to_le_bytes());
                let client = offset_of!(EvictionHeader, client);
                eviction[client..client + 16].copy_from_slice(&request.header.client.to_le_bytes());
                eviction
            }
            Answer::Payload(_)
            | Answer::Committed(..)
            | Answer::Status(_)
            | Answer::Rejected(_)
            | Answer::Raw(_) => reply_frame(&request, answer),
        };
        if stream.write_all(frame).await.0.is_err() || stream.flush().await.is_err() {
            return;
        }
    }
}

impl State {
    fn default_answer(&self, request: &Request) -> Answer {
        if request.header.operation == Operation::Register {
            let registration = self.registrations.replace_with(|count| *count + 1);
            return Answer::Payload(signed_in(FIRST_SESSION + registration));
        }
        match request.code {
            BIND_SESSION_CODE => Answer::Payload(signed_in(request.header.session)),
            PING_CODE => Answer::Payload(Vec::new()),
            GET_CLUSTER_METADATA_CODE => Answer::Payload(roster(&[self.address], 0)),
            _ => Answer::Status(IggyError::InvalidCommand),
        }
    }
}

fn signed_in(session: u64) -> Vec<u8> {
    LoginRegisterResponse {
        user_id: TEST_USER,
        session,
        server_protocol_version: IGGY_PROTOCOL_VERSION,
        server_version: WireName::new("test").unwrap(),
    }
    .to_bytes()
    .to_vec()
}

fn reply_frame(request: &Request, answer: Answer) -> Vec<u8> {
    let operation = request.header.operation;
    let result_framed = operation.is_result_framed() || operation == Operation::Register;
    let (status, commit, body) = match answer {
        Answer::Payload(payload) => (0, 0, success_body(result_framed, &payload)),
        Answer::Committed(commit, payload) => (0, commit, success_body(result_framed, &payload)),
        Answer::Status(error) => (error.as_code(), 0, Vec::new()),
        Answer::Rejected(error) => {
            let mut body = vec![0_u8; REJECTION_SECTION_LEN];
            write_rejection_section(&mut body, error.as_code());
            (0, 0, body)
        }
        Answer::Raw(body) => (0, 0, body),
        Answer::Silent | Answer::Close | Answer::Evict(_) => unreachable!(),
    };
    let reply = ReplyHeader {
        command: Command::Reply,
        operation,
        size: u32::try_from(HEADER_SIZE + body.len()).unwrap(),
        client: request.header.client,
        request: request.header.request,
        commit,
        status,
        ..Default::default()
    };
    let mut frame = BytesMut::with_capacity(HEADER_SIZE + body.len());
    frame.put_slice(bytemuck::bytes_of(&reply));
    frame.put_slice(&body);
    frame.to_vec()
}

fn success_body(result_framed: bool, payload: &[u8]) -> Vec<u8> {
    let mut body = Vec::with_capacity(size_of::<u32>() + payload.len());
    if result_framed {
        body.extend_from_slice(&0_u32.to_le_bytes());
    }
    body.extend_from_slice(payload);
    body
}
