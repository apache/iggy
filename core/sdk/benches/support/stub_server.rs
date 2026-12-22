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

//! A server that knows one topic and stores nothing: it answers what a producer asks for and
//! counts what it receives. It runs on a thread of its own, so a benchmark does not share its
//! runtime with it.

use bytes::Bytes;
use iggy::prelude::{Client, IggyClient, SendMessagesConfirmationResponse};
use iggy_binary_protocol::batch::decode_batch_slice;
use iggy_binary_protocol::codes::{
    BIND_SESSION_CODE, GET_CLUSTER_METADATA_CODE, GET_PARTITION_EPOCH_ROUTE_CODE, GET_TOPIC_CODE,
    LOGIN_REGISTER_CODE, SEND_MESSAGES_CODE,
};
use iggy_binary_protocol::consensus::{HEADER_SIZE, NON_REPLICATED_CODE_RANGE};
use iggy_binary_protocol::requests::messages::SendMessagesHeader;
use iggy_binary_protocol::responses::messages::{
    PartitionEpochRouteResponse, SendMessagesResponse,
};
use iggy_binary_protocol::responses::streams::get_stream::TopicResponse;
use iggy_binary_protocol::responses::system::{ClusterMetadataResponse, ClusterNodeResponse};
use iggy_binary_protocol::responses::topics::GetTopicResponse;
use iggy_binary_protocol::responses::users::LoginRegisterResponse;
use iggy_binary_protocol::{
    Command, IGGY_PROTOCOL_VERSION, Operation, PrepareHeader, ReplyHeader, RequestHeader,
    WireDecode, WireEncode, WireName, WireOptions, WirePartitioning,
};
use iggy_common::{ClusterNodeRole, ClusterNodeStatus};
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::runtime::Builder;
use tokio::sync::Notify;

pub const STREAM: &str = "stream";
pub const TOPIC: &str = "topic";
const SESSION: u64 = 1;
/// Small enough that the body of a large write skips the buffer, which saves a copy.
const READ_BUFFER: usize = 64 * 1024;

/// What the server received since the last [`StubServer::expect`].
#[derive(Default)]
pub struct Received {
    /// The messages of each partition.
    pub messages: Vec<u64>,
    pub writes: u64,
    /// The requests for the topic or for a partition route.
    pub lookups: u64,
    /// The batch of each write with its partition, if the server keeps them.
    batches: Vec<(u32, Bytes)>,
    expected: u64,
    keeps_batches: bool,
}

struct State {
    partitions: u32,
    reply_delay: Duration,
    address: SocketAddr,
    received: Mutex<Received>,
    complete: Notify,
    stop: Notify,
}

/// Dropping it stops the server and waits for its thread, so that the next case starts without it.
pub struct StubServer {
    state: Arc<State>,
    thread: Option<thread::JoinHandle<()>>,
}

impl Received {
    /// The message ids of the kept batches, in the order each partition got them.
    #[expect(clippy::expect_used, reason = "the client sends valid batches")]
    pub fn ids(&self) -> Vec<Vec<u128>> {
        let mut ids = vec![Vec::new(); self.messages.len()];
        for (partition_id, batch) in &self.batches {
            let batch = decode_batch_slice(batch).expect("a valid batch");
            ids[*partition_id as usize].extend(batch.iter().map(|message| message.header.id));
        }
        ids
    }
}

impl StubServer {
    /// Serves a topic of `partitions` partitions on a free local port until it is dropped.
    /// Each write gets its reply after `reply_delay`, however many others wait for theirs.
    #[expect(
        clippy::expect_used,
        reason = "a benchmark cannot go on without its server"
    )]
    pub fn start(partitions: u32, reply_delay: Duration) -> Self {
        let listener =
            std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("a free local port");
        listener
            .set_nonblocking(true)
            .expect("a non-blocking listener");
        let state = Arc::new(State {
            partitions,
            reply_delay,
            address: listener.local_addr().expect("a bound listener"),
            received: Mutex::default(),
            complete: Notify::new(),
            stop: Notify::new(),
        });
        let served = Arc::clone(&state);
        let thread = thread::spawn(move || {
            let runtime = Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("a runtime");
            runtime.block_on(async {
                let listener = TcpListener::from_std(listener).expect("a listener");
                loop {
                    let accepted = tokio::select! {
                        accepted = listener.accept() => accepted,
                        () = served.stop.notified() => return,
                    };
                    let Ok((stream, _)) = accepted else {
                        return;
                    };
                    stream.set_nodelay(true).expect("a connected socket");
                    let _: tokio::task::JoinHandle<()> =
                        tokio::spawn(Arc::clone(&served).serve(stream));
                }
            });
        });
        Self {
            state,
            thread: Some(thread),
        }
    }

    /// A client that signed in.
    #[expect(clippy::expect_used, reason = "the server accepts every sign-in")]
    pub async fn connect(&self) -> IggyClient {
        let address = self.state.address;
        let client =
            IggyClient::from_connection_string(&format!("iggy://iggy:iggy@{address}?nodelay=true"))
                .expect("a valid connection string");
        Client::connect(&client).await.expect("a connection");
        client
    }

    /// Forgets what it received, and waits for `messages` from now on.
    pub fn expect(&self, messages: u64, keeps_batches: bool) {
        *self.state.received() = Received {
            messages: vec![0; self.state.partitions as usize],
            expected: messages,
            keeps_batches,
            ..Received::default()
        };
    }

    /// Waits until the expected messages arrived.
    pub async fn complete(&self) {
        self.state.complete.notified().await;
    }

    pub fn take_received(&self) -> Received {
        std::mem::take(&mut *self.state.received())
    }
}

impl Drop for StubServer {
    fn drop(&mut self) {
        self.state.stop.notify_one();
        if let Some(thread) = self.thread.take() {
            // A panic of the server already failed the case.
            let _: Option<()> = thread.join().ok();
        }
    }
}

impl State {
    fn received(&self) -> MutexGuard<'_, Received> {
        self.received.lock().unwrap_or_else(PoisonError::into_inner)
    }

    #[expect(
        clippy::expect_used,
        reason = "the client sends whole frames with valid headers"
    )]
    async fn serve(self: Arc<Self>, stream: TcpStream) {
        let (reader, mut writer) = stream.into_split();
        let mut reader = BufReader::with_capacity(READ_BUFFER, reader);
        let (replies, ready) = flume::unbounded::<Vec<u8>>();
        let _: tokio::task::JoinHandle<()> = tokio::spawn(async move {
            while let Ok(reply) = ready.recv_async().await {
                if writer.write_all(&reply).await.is_err() {
                    return;
                }
            }
        });
        let mut header = [0; HEADER_SIZE];
        // Kept between writes, because a new one for each would add to the time of the producer.
        let mut buffer = Vec::new();
        while reader.read_exact(&mut header).await.is_ok() {
            let request: RequestHeader =
                bytemuck::checked::try_pod_read_unaligned(&header).expect("a request header");
            let size = request.size as usize - HEADER_SIZE;
            if buffer.len() < size {
                buffer.resize(size, 0);
            }
            let body = &mut buffer[..size];
            if reader.read_exact(body).await.is_err() {
                return;
            }
            let code = code_of(&request);
            let reply = if code == SEND_MESSAGES_CODE {
                self.write(&request, body)
            } else {
                answer(&request, &self.look_up(code))
            };
            if code == SEND_MESSAGES_CODE && !self.reply_delay.is_zero() {
                let replies = replies.clone();
                let delay = self.reply_delay;
                let _: tokio::task::JoinHandle<()> = tokio::spawn(async move {
                    tokio::time::sleep(delay).await;
                    // The client can be gone by now.
                    let _: Option<()> = replies.send(reply).ok();
                });
            } else if replies.send(reply).is_err() {
                return;
            }
        }
    }

    /// Counts a write, and confirms it at the next offset of its partition.
    #[expect(
        clippy::expect_used,
        clippy::panic,
        reason = "the client sends valid batches and picks the partition of each"
    )]
    fn write(&self, request: &RequestHeader, body: &[u8]) -> Vec<u8> {
        let (length, metadata) = body.split_first_chunk().expect("a metadata length");
        let length = u32::from_le_bytes(*length) as usize;
        let metadata =
            SendMessagesHeader::decode_from(&metadata[..length]).expect("a metadata section");
        let WirePartitioning::PartitionId(partition_id) = metadata.partitioning else {
            panic!("the client picks the partition: {metadata:?}");
        };
        let mut received = self.received();
        let count = received
            .messages
            .get_mut(partition_id as usize)
            .expect("a partition of the topic");
        let base_offset = *count;
        *count += u64::from(metadata.messages_count);
        received.writes += 1;
        if received.keeps_batches {
            let batch = Bytes::copy_from_slice(&body[size_of::<u32>() + length..]);
            received.batches.push((partition_id, batch));
        }
        if received.messages.iter().sum::<u64>() == received.expected {
            self.complete.notify_one();
        }
        drop(received);
        let confirmation = SendMessagesResponse {
            confirmations: vec![SendMessagesConfirmationResponse {
                stream_id: 1,
                topic_id: 1,
                partition_id,
                base_offset,
            }],
        };
        committed(request, base_offset + 1, &confirmation.to_bytes())
    }

    #[expect(clippy::expect_used, reason = "the names are short")]
    fn look_up(&self, code: u32) -> Bytes {
        let name = |name: &str| WireName::new(name).expect("a valid name");
        match code {
            LOGIN_REGISTER_CODE | BIND_SESSION_CODE => LoginRegisterResponse {
                user_id: 1,
                session: SESSION,
                server_protocol_version: IGGY_PROTOCOL_VERSION,
                server_version: name("stub"),
            }
            .to_bytes(),
            GET_CLUSTER_METADATA_CODE => ClusterMetadataResponse {
                name: "stub".to_owned(),
                nodes: vec![ClusterNodeResponse {
                    replica_id: 0,
                    name: "stub".to_owned(),
                    ip: self.address.ip().to_string(),
                    tcp_port: self.address.port(),
                    quic_port: 0,
                    http_port: 0,
                    websocket_port: 0,
                    role: ClusterNodeRole::Leader as u8,
                    status: ClusterNodeStatus::Healthy as u8,
                }],
            }
            .to_bytes(),
            GET_PARTITION_EPOCH_ROUTE_CODE => {
                self.received().lookups += 1;
                PartitionEpochRouteResponse {
                    incarnation: 1,
                    configuration_epoch: 0,
                    metadata_op: 1,
                    view: 0,
                    partitions_count: self.partitions,
                    primary_replica: 0,
                }
                .to_bytes()
            }
            GET_TOPIC_CODE => {
                self.received().lookups += 1;
                GetTopicResponse {
                    topic: TopicResponse {
                        id: 1,
                        created_at: 0,
                        partitions_count: self.partitions,
                        size_bytes: 0,
                        messages_count: 0,
                        name: name(TOPIC),
                        options: WireOptions::empty(),
                        derived_options: WireOptions::empty(),
                    },
                    partitions: Vec::new(),
                }
                .to_bytes()
            }
            // Such as a heartbeat.
            _ => Bytes::new(),
        }
    }
}

fn code_of(request: &RequestHeader) -> u32 {
    if request.operation == Operation::Register {
        return LOGIN_REGISTER_CODE;
    }
    if request.operation == Operation::NonReplicated {
        let mut code = [0; size_of::<u32>()];
        code.copy_from_slice(&request.reserved[NON_REPLICATED_CODE_RANGE]);
        return u32::from_le_bytes(code);
    }
    request.operation.to_command_code().unwrap_or_default()
}

/// The reply to a request that commits nothing.
fn answer(request: &RequestHeader, body: &[u8]) -> Vec<u8> {
    let header = ReplyHeader {
        command: Command::Reply,
        operation: Operation::NonReplicated,
        request: request.request,
        size: frame_size(body),
        ..ReplyHeader::default()
    };
    frame(&header, body)
}

/// The reply to a write that committed at `op`.
fn committed(request: &RequestHeader, op: u64, body: &[u8]) -> Vec<u8> {
    let prepare = PrepareHeader {
        operation: request.operation,
        client: request.client,
        request: request.request,
        request_checksum: request.request_checksum,
        partition_incarnation: request.partition_incarnation,
        op,
        ..PrepareHeader::default()
    };
    frame(&ReplyHeader::from_prepare(&prepare, frame_size(body)), body)
}

#[expect(clippy::expect_used, reason = "the replies are small")]
fn frame_size(body: &[u8]) -> u32 {
    u32::try_from(HEADER_SIZE + body.len()).expect("a small reply")
}

fn frame(header: &ReplyHeader, body: &[u8]) -> Vec<u8> {
    let mut frame = bytemuck::bytes_of(header).to_vec();
    frame.extend_from_slice(body);
    frame
}
